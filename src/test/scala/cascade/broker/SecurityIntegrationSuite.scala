package cascade.broker

import cascade.protocol.*
import cascade.security.*
import munit.FunSuite
import org.apache.kafka.clients.CommonClientConfigs
import org.apache.kafka.clients.admin.{Admin, AdminClientConfig}
import org.apache.kafka.clients.producer.{KafkaProducer, ProducerConfig, ProducerRecord}
import org.apache.kafka.common.config.{SaslConfigs, SslConfigs}
import org.apache.kafka.common.errors.TopicAuthorizationException
import org.apache.kafka.common.serialization.ByteArraySerializer

import java.io.{BufferedInputStream, BufferedOutputStream, DataInputStream, DataOutputStream}
import java.net.Socket
import java.nio.file.Files
import java.time.Duration
import java.util.Properties
import java.util.concurrent.TimeUnit

final class SecurityIntegrationSuite extends FunSuite:
  test("Kafka clients negotiate TLS with the broker") {
    val directory = Files.createTempDirectory("cascade-tls-integration")
    val keyStore = SecurityTestSupport.createKeyStore(directory)
    val broker = KafkaBroker(
      BrokerConfig(
        bindHost = "127.0.0.1",
        port = 0,
        advertisedHost = "127.0.0.1",
        dataDirectory = directory.resolve("data"),
        security = BrokerSecurityConfig(
          protocol = SecurityProtocol.Ssl,
          tls = TlsConfig(keyStore = Some(keyStore), keyStorePassword = Some(SecurityTestSupport.StorePassword))
        )
      )
    )
    try
      broker.start()
      val properties = Properties()
      properties.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, broker.bootstrapServers)
      properties.put(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, "SSL")
      properties.put(SslConfigs.SSL_TRUSTSTORE_LOCATION_CONFIG, keyStore.toString)
      properties.put(SslConfigs.SSL_TRUSTSTORE_PASSWORD_CONFIG, SecurityTestSupport.StorePassword)
      properties.put(SslConfigs.SSL_TRUSTSTORE_TYPE_CONFIG, "PKCS12")
      val admin = Admin.create(properties)
      try assertEquals(admin.describeMetadataQuorum().quorumInfo().get(10, TimeUnit.SECONDS).leaderId(), 1)
      finally admin.close(Duration.ofSeconds(5))
    finally
      broker.close()
      SecurityTestSupport.deleteTree(directory)
  }

  test("advertises and negotiates Kafka SASL PLAIN framing") {
    val directory = Files.createTempDirectory("cascade-sasl-handshake")
    val credentials = directory.resolve("users.conf")
    val password = "test-password".toCharArray
    Files.writeString(credentials, s"alice=${CredentialHash.create(password, CredentialHash.MinimumIterations)}\n")
    val broker = KafkaBroker(
      BrokerConfig(
        bindHost = "127.0.0.1",
        port = 0,
        advertisedHost = "127.0.0.1",
        dataDirectory = directory.resolve("data"),
        security = BrokerSecurityConfig(
          protocol = SecurityProtocol.SaslPlaintext,
          authentication = AuthenticationConfig(credentialsFile = Some(credentials))
        )
      )
    )
    try
      broker.start()
      val socket = Socket("127.0.0.1", broker.boundPort)
      try
        val input = DataInputStream(BufferedInputStream(socket.getInputStream))
        val output = DataOutputStream(BufferedOutputStream(socket.getOutputStream))
        val request = ByteWriter()
          .writeShort(ApiKey.SaslHandshake)
          .writeShort(1)
          .writeInt(7)
          .writeNullableString(Some("security-test"))
          .writeString("PLAIN")
          .result()
        output.writeInt(request.length)
        output.write(request)
        output.flush()
        val response = new Array[Byte](input.readInt())
        input.readFully(response)
        val cursor = ByteCursor(response)
        assertEquals(cursor.readInt(), 7)
        assertEquals(cursor.readShort(), Errors.None)
        assertEquals(cursor.readArray(cursor.readString()), Vector("PLAIN"))
        cursor.ensureFullyRead()
      finally socket.close()
    finally
      java.util.Arrays.fill(password, '\u0000')
      broker.close()
      SecurityTestSupport.deleteTree(directory)
  }

  test("advertises only the configured PLAIN and SCRAM mechanisms") {
    val directory = Files.createTempDirectory("cascade-sasl-mechanisms")
    val credentials = directory.resolve("users.conf")
    val scramCredentials = directory.resolve("scram-users.conf")
    val password = "mechanism-password".toCharArray
    Files.writeString(credentials, s"alice=${CredentialHash.create(password, CredentialHash.MinimumIterations)}\n")
    Files.writeString(
      scramCredentials,
      CredentialTool.generateScramLine(
        "alice",
        password,
        SaslMechanism.ScramSha256,
        ScramCredential.MinimumIterations
      ) + "\n"
    )
    val broker = KafkaBroker(
      BrokerConfig(
        bindHost = "127.0.0.1",
        port = 0,
        advertisedHost = "127.0.0.1",
        dataDirectory = directory.resolve("data"),
        security = BrokerSecurityConfig(
          protocol = SecurityProtocol.SaslPlaintext,
          authentication = AuthenticationConfig(
            credentialsFile = Some(credentials),
            scramCredentialsFile = Some(scramCredentials),
            mechanisms = Vector(SaslMechanism.ScramSha256, SaslMechanism.Plain)
          )
        )
      )
    )
    try
      broker.start()
      val socket = Socket("127.0.0.1", broker.boundPort)
      try
        val input = DataInputStream(BufferedInputStream(socket.getInputStream))
        val output = DataOutputStream(BufferedOutputStream(socket.getOutputStream))
        val request = ByteWriter()
          .writeShort(ApiKey.SaslHandshake)
          .writeShort(1)
          .writeInt(8)
          .writeNullableString(Some("mechanism-test"))
          .writeString("SCRAM-SHA-256")
          .result()
        output.writeInt(request.length)
        output.write(request)
        output.flush()
        val response = new Array[Byte](input.readInt())
        input.readFully(response)
        val cursor = ByteCursor(response)
        assertEquals(cursor.readInt(), 8)
        assertEquals(cursor.readShort(), Errors.None)
        assertEquals(cursor.readArray(cursor.readString()), Vector("SCRAM-SHA-256", "PLAIN"))
        cursor.ensureFullyRead()
      finally socket.close()
    finally
      java.util.Arrays.fill(password, '\u0000')
      broker.close()
      SecurityTestSupport.deleteTree(directory)
  }

  test("completes a Kafka-framed SCRAM challenge before admitting requests") {
    val directory = Files.createTempDirectory("cascade-scram-framing")
    val scramCredentials = directory.resolve("scram-users.conf")
    val password = "raw-scram-password".toCharArray
    Files.writeString(
      scramCredentials,
      CredentialTool.generateScramLine(
        "alice",
        password,
        SaslMechanism.ScramSha256,
        ScramCredential.MinimumIterations
      ) + "\n"
    )
    val broker = KafkaBroker(
      BrokerConfig(
        bindHost = "127.0.0.1",
        port = 0,
        advertisedHost = "127.0.0.1",
        dataDirectory = directory.resolve("data"),
        security = BrokerSecurityConfig(
          protocol = SecurityProtocol.SaslPlaintext,
          authentication = AuthenticationConfig(
            scramCredentialsFile = Some(scramCredentials),
            mechanisms = Vector(SaslMechanism.ScramSha256)
          )
        )
      )
    )
    try
      broker.start()
      val socket = Socket("127.0.0.1", broker.boundPort)
      try
        val input = DataInputStream(BufferedInputStream(socket.getInputStream))
        val output = DataOutputStream(BufferedOutputStream(socket.getOutputStream))
        val handshake = exchange(
          input,
          output,
          ByteWriter().writeShort(ApiKey.SaslHandshake).writeShort(1).writeInt(10)
            .writeNullableString(Some("raw-scram")).writeString("SCRAM-SHA-256").result()
        )
        assertEquals(handshake.readInt(), 10)
        assertEquals(handshake.readShort(), Errors.None)
        assertEquals(handshake.readArray(handshake.readString()), Vector("SCRAM-SHA-256"))
        handshake.ensureFullyRead()

        val firstBare = "n=alice,r=CLIENTNONCE"
        val challenge = exchange(
          input,
          output,
          ByteWriter().writeShort(ApiKey.SaslAuthenticate).writeShort(1).writeInt(11)
            .writeNullableString(Some("raw-scram")).writeByteArray(s"n,,$firstBare".getBytes()).result()
        )
        assertEquals(challenge.readInt(), 11)
        assertEquals(challenge.readShort(), Errors.None)
        assertEquals(challenge.readNullableString(), None)
        val serverFirst = String(challenge.readByteArray())
        challenge.readLong()
        challenge.ensureFullyRead()

        val response = ScramTestClient.respond(SaslMechanism.ScramSha256, password, firstBare, serverFirst)
        val completed = exchange(
          input,
          output,
          ByteWriter().writeShort(ApiKey.SaslAuthenticate).writeShort(1).writeInt(12)
            .writeNullableString(Some("raw-scram")).writeByteArray(response.clientFinal.getBytes()).result()
        )
        assertEquals(completed.readInt(), 12)
        assertEquals(completed.readShort(), Errors.None)
        assertEquals(completed.readNullableString(), None)
        assertEquals(String(completed.readByteArray()), response.expectedServerFinal)
        completed.readLong()
        completed.ensureFullyRead()

        val metadata = exchange(
          input,
          output,
          ByteWriter().writeShort(ApiKey.Metadata).writeShort(4).writeInt(13)
            .writeNullableString(Some("raw-scram")).writeInt(-1).writeBoolean(false).result()
        )
        assertEquals(metadata.readInt(), 13)

        val renegotiation = exchange(
          input,
          output,
          ByteWriter().writeShort(ApiKey.SaslHandshake).writeShort(1).writeInt(14)
            .writeNullableString(Some("raw-scram")).writeString("SCRAM-SHA-256").result()
        )
        assertEquals(renegotiation.readInt(), 14)
        assertEquals(renegotiation.readShort(), Errors.IllegalSaslState)
      finally socket.close()
    finally
      java.util.Arrays.fill(password, '\u0000')
      broker.close()
      SecurityTestSupport.deleteTree(directory)
  }

  test("authenticates the Kafka Admin client with SCRAM-SHA-256") {
    val directory = Files.createTempDirectory("cascade-kafka-scram-256")
    val scramCredentials = directory.resolve("scram-users.conf")
    val audit = directory.resolve("audit.jsonl")
    val password = "kafka-scram-256-password".toCharArray
    Files.writeString(
      scramCredentials,
      CredentialTool.generateScramLine(
        "alice",
        password,
        SaslMechanism.ScramSha256,
        ScramCredential.MinimumIterations
      ) + "\n"
    )
    val broker = KafkaBroker(
      BrokerConfig(
        bindHost = "127.0.0.1",
        port = 0,
        advertisedHost = "127.0.0.1",
        dataDirectory = directory.resolve("data"),
        security = BrokerSecurityConfig(
          protocol = SecurityProtocol.SaslPlaintext,
          authentication = AuthenticationConfig(
            scramCredentialsFile = Some(scramCredentials),
            mechanisms = Vector(SaslMechanism.ScramSha256)
          ),
          audit = AuditConfig(Some(audit))
        )
      )
    )
    try
      broker.start()
      val properties = Properties()
      properties.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, broker.bootstrapServers)
      properties.put(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, "SASL_PLAINTEXT")
      properties.put(SaslConfigs.SASL_MECHANISM, "SCRAM-SHA-256")
      properties.put(
        SaslConfigs.SASL_JAAS_CONFIG,
        "org.apache.kafka.common.security.scram.ScramLoginModule required username=\"alice\" password=\"kafka-scram-256-password\";"
      )
      val admin = Admin.create(properties)
      try assertEquals(admin.describeMetadataQuorum().quorumInfo().get(10, TimeUnit.SECONDS).leaderId(), 1)
      finally admin.close(Duration.ofSeconds(5))

      val authentication = broker.metricsSnapshot.authentication
      assert(authentication.mechanisms.find(_.mechanism == "SCRAM-SHA-256").exists(_.successes > 0L))
      val events = Files.readString(audit)
      assert(events.contains("\"mechanism\":\"SCRAM-SHA-256\""))
      assert(events.contains("\"decision\":\"allowed\""))
    finally
      java.util.Arrays.fill(password, '\u0000')
      broker.close()
      SecurityTestSupport.deleteTree(directory)
  }

  test("authenticates Apache Kafka clients with framed SASL PLAIN") {
    val directory = Files.createTempDirectory("cascade-sasl-client")
    val credentials = directory.resolve("users.conf")
    val password = "kafka-client-password".toCharArray
    Files.writeString(credentials, s"alice=${CredentialHash.create(password, CredentialHash.MinimumIterations)}\n")
    val broker = KafkaBroker(
      BrokerConfig(
        bindHost = "127.0.0.1",
        port = 0,
        advertisedHost = "127.0.0.1",
        dataDirectory = directory.resolve("data"),
        security = BrokerSecurityConfig(
          protocol = SecurityProtocol.SaslPlaintext,
          authentication = AuthenticationConfig(credentialsFile = Some(credentials))
        )
      )
    )
    try
      broker.start()
      val properties = Properties()
      properties.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, broker.bootstrapServers)
      properties.put(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, "SASL_PLAINTEXT")
      properties.put(SaslConfigs.SASL_MECHANISM, "PLAIN")
      properties.put(
        SaslConfigs.SASL_JAAS_CONFIG,
        "org.apache.kafka.common.security.plain.PlainLoginModule required username=\"alice\" password=\"kafka-client-password\";"
      )
      val admin = Admin.create(properties)
      try assertEquals(admin.describeMetadataQuorum().quorumInfo().get(10, TimeUnit.SECONDS).leaderId(), 1)
      finally admin.close(Duration.ofSeconds(5))
    finally
      java.util.Arrays.fill(password, '\u0000')
      broker.close()
      SecurityTestSupport.deleteTree(directory)
  }

  test("encrypts SASL authentication and applies rotated credentials to new connections") {
    val directory = Files.createTempDirectory("cascade-sasl-ssl")
    val keyStore = SecurityTestSupport.createKeyStore(directory)
    val credentials = directory.resolve("users.conf")
    val firstPassword = "first-client-password".toCharArray
    val secondPassword = "rotated-client-password".toCharArray
    Files.writeString(credentials, s"alice=${CredentialHash.create(firstPassword, CredentialHash.MinimumIterations)}\n")
    val broker = KafkaBroker(
      BrokerConfig(
        bindHost = "127.0.0.1",
        port = 0,
        advertisedHost = "127.0.0.1",
        dataDirectory = directory.resolve("data"),
        security = BrokerSecurityConfig(
          protocol = SecurityProtocol.SaslSsl,
          tls = TlsConfig(keyStore = Some(keyStore), keyStorePassword = Some(SecurityTestSupport.StorePassword)),
          authentication = AuthenticationConfig(credentialsFile = Some(credentials), reloadIntervalMillis = 0L)
        )
      )
    )
    try
      broker.start()
      assertSecureAdmin(broker, keyStore, "first-client-password")

      Files.writeString(credentials, s"alice=${CredentialHash.create(secondPassword, CredentialHash.MinimumIterations)}\n")
      assertSecureAdmin(broker, keyStore, "rotated-client-password")

      val rejected = Admin.create(secureSaslProperties(broker, keyStore, "first-client-password"))
      try intercept[java.util.concurrent.ExecutionException] {
        rejected.describeMetadataQuorum().quorumInfo().get(5, TimeUnit.SECONDS)
      }
      finally rejected.close(Duration.ofSeconds(1))
    finally
      java.util.Arrays.fill(firstPassword, '\u0000')
      java.util.Arrays.fill(secondPassword, '\u0000')
      broker.close()
      SecurityTestSupport.deleteTree(directory)
  }

  test("enforces topic ACLs before records reach storage") {
    val directory = Files.createTempDirectory("cascade-topic-acls")
    val credentials = directory.resolve("users.conf")
    val acls = directory.resolve("acls.conf")
    val audit = directory.resolve("security-audit.jsonl")
    val password = "acl-client-password".toCharArray
    Files.writeString(credentials, s"alice=${CredentialHash.create(password, CredentialHash.MinimumIterations)}\n")
    Files.writeString(
      acls,
      """allow alice Describe Topic *
        |allow alice Create Topic *
        |allow alice Write Topic allowed
        |allow alice IdempotentWrite Cluster cascade
        |""".stripMargin
    )
    val broker = KafkaBroker(
      BrokerConfig(
        bindHost = "127.0.0.1",
        port = 0,
        advertisedHost = "127.0.0.1",
        dataDirectory = directory.resolve("data"),
        security = BrokerSecurityConfig(
          protocol = SecurityProtocol.SaslPlaintext,
          authentication = AuthenticationConfig(credentialsFile = Some(credentials)),
          authorization = AuthorizationConfig(aclFile = Some(acls)),
          audit = AuditConfig(path = Some(audit))
        )
      )
    )
    try
      broker.start()
      val properties = Properties()
      properties.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, broker.bootstrapServers)
      properties.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, classOf[ByteArraySerializer].getName)
      properties.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, classOf[ByteArraySerializer].getName)
      properties.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "false")
      properties.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, "5000")
      properties.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, "3000")
      properties.put(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, "SASL_PLAINTEXT")
      properties.put(SaslConfigs.SASL_MECHANISM, "PLAIN")
      properties.put(
        SaslConfigs.SASL_JAAS_CONFIG,
        "org.apache.kafka.common.security.plain.PlainLoginModule required username=\"alice\" password=\"acl-client-password\";"
      )
      val producer = KafkaProducer[Array[Byte], Array[Byte]](properties)
      try
        assertEquals(
          producer.send(new ProducerRecord[Array[Byte], Array[Byte]]("allowed", "accepted".getBytes())).get(10, TimeUnit.SECONDS).offset(),
          0L
        )
        val rejected = intercept[java.util.concurrent.ExecutionException] {
          producer.send(new ProducerRecord[Array[Byte], Array[Byte]]("blocked", "rejected".getBytes())).get(10, TimeUnit.SECONDS)
        }
        assert(rejected.getCause.isInstanceOf[TopicAuthorizationException])
        val events = Files.readString(audit)
        assert(events.contains("\"event\":\"authentication\""))
        assert(events.contains("\"decision\":\"denied\""))
        assert(events.contains("\"resource\":\"blocked\""))
      finally producer.close(Duration.ofSeconds(5))
    finally
      java.util.Arrays.fill(password, '\u0000')
      broker.close()
      SecurityTestSupport.deleteTree(directory)
  }

  test("sheds connections beyond the configured global cap") {
    val directory = Files.createTempDirectory("cascade-connection-cap")
    val broker = KafkaBroker(
      BrokerConfig(
        bindHost = "127.0.0.1",
        port = 0,
        advertisedHost = "127.0.0.1",
        dataDirectory = directory,
        security = BrokerSecurityConfig(resources = ResourceLimits(maxConnections = 1, maxConnectionsPerIp = 1))
      )
    )
    try
      broker.start()
      val first = Socket("127.0.0.1", broker.boundPort)
      try
        val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5)
        while broker.connectionAdmissionSnapshot.active != 1 && System.nanoTime() < deadline do Thread.sleep(10)
        assertEquals(broker.connectionAdmissionSnapshot.active, 1)

        val rejected = Socket("127.0.0.1", broker.boundPort)
        try
          rejected.setSoTimeout(5000)
          assertEquals(rejected.getInputStream.read(), -1)
          assertEquals(broker.connectionAdmissionSnapshot.rejected, 1L)
        finally rejected.close()
      finally first.close()
    finally
      broker.close()
      SecurityTestSupport.deleteTree(directory)
  }

  test("sheds requests whose principal quota exceeds the maximum throttle") {
    val directory = Files.createTempDirectory("cascade-request-quota")
    val broker = KafkaBroker(
      BrokerConfig(
        bindHost = "127.0.0.1",
        port = 0,
        advertisedHost = "127.0.0.1",
        dataDirectory = directory,
        security = BrokerSecurityConfig(
          resources = ResourceLimits(
            requestBytesPerSecond = 1024L,
            requestBurstBytes = 1L,
            maxThrottleMillis = 0L
          )
        )
      )
    )
    try
      broker.start()
      val socket = Socket("127.0.0.1", broker.boundPort)
      try
        socket.setSoTimeout(5000)
        val request = ByteWriter()
          .writeShort(ApiKey.ApiVersions)
          .writeShort(0)
          .writeInt(1)
          .writeNullableString(Some("quota-test"))
          .result()
        val output = DataOutputStream(socket.getOutputStream)
        output.writeInt(request.length)
        output.write(request)
        output.flush()
        assertEquals(socket.getInputStream.read(), -1)
        assertEquals(broker.requestQuotaSnapshot.rejected, 1L)
      finally socket.close()
    finally
      broker.close()
      SecurityTestSupport.deleteTree(directory)
  }

  test("applies ACL rotation to live broker traffic without a restart") {
    val directory = Files.createTempDirectory("cascade-live-acl-rotation")
    val credentials = directory.resolve("users.conf")
    val acls = directory.resolve("acls.conf")
    val password = "acl-rotation-password".toCharArray
    Files.writeString(credentials, s"alice=${CredentialHash.create(password, CredentialHash.MinimumIterations)}\n")

    def writeAcl(effect: String): Unit =
      Files.writeString(
        acls,
        s"""allow alice Describe Topic rotating
           |allow alice Create Topic rotating
           |$effect alice Write Topic rotating
           |""".stripMargin
      ): Unit

    writeAcl("allow")
    val broker = KafkaBroker(
      BrokerConfig(
        bindHost = "127.0.0.1",
        port = 0,
        advertisedHost = "127.0.0.1",
        dataDirectory = directory.resolve("data"),
        security = BrokerSecurityConfig(
          protocol = SecurityProtocol.SaslPlaintext,
          authentication = AuthenticationConfig(credentialsFile = Some(credentials)),
          authorization = AuthorizationConfig(aclFile = Some(acls), reloadIntervalMillis = 0L)
        )
      )
    )
    try
      broker.start()
      val first = KafkaProducer[Array[Byte], Array[Byte]](plainSaslProducerProperties(broker))
      try
        assertEquals(
          first.send(new ProducerRecord[Array[Byte], Array[Byte]]("rotating", "first".getBytes())).get(10, TimeUnit.SECONDS).offset(),
          0L
        )
        writeAcl("deny")
        val denied = intercept[java.util.concurrent.ExecutionException] {
          first.send(new ProducerRecord[Array[Byte], Array[Byte]]("rotating", "blocked".getBytes())).get(10, TimeUnit.SECONDS)
        }
        assert(denied.getCause.isInstanceOf[TopicAuthorizationException])
      finally first.close(Duration.ofSeconds(5))

      writeAcl("allow")
      val second = KafkaProducer[Array[Byte], Array[Byte]](plainSaslProducerProperties(broker))
      try
        assertEquals(
          second.send(new ProducerRecord[Array[Byte], Array[Byte]]("rotating", "second".getBytes())).get(10, TimeUnit.SECONDS).offset(),
          1L
        )
      finally second.close(Duration.ofSeconds(5))
    finally
      java.util.Arrays.fill(password, '\u0000')
      broker.close()
      SecurityTestSupport.deleteTree(directory)
  }

  private def plainSaslProducerProperties(broker: KafkaBroker): Properties =
    val properties = Properties()
    properties.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, broker.bootstrapServers)
    properties.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, classOf[ByteArraySerializer].getName)
    properties.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, classOf[ByteArraySerializer].getName)
    properties.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "false")
    properties.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, "3000")
    properties.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, "5000")
    properties.put(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, "SASL_PLAINTEXT")
    properties.put(SaslConfigs.SASL_MECHANISM, "PLAIN")
    properties.put(
      SaslConfigs.SASL_JAAS_CONFIG,
      "org.apache.kafka.common.security.plain.PlainLoginModule required username=\"alice\" password=\"acl-rotation-password\";"
    )
    properties

  private def exchange(input: DataInputStream, output: DataOutputStream, request: Array[Byte]): ByteCursor =
    output.writeInt(request.length)
    output.write(request)
    output.flush()
    val response = new Array[Byte](input.readInt())
    input.readFully(response)
    ByteCursor(response)

  private def assertSecureAdmin(broker: KafkaBroker, keyStore: java.nio.file.Path, password: String): Unit =
    val admin = Admin.create(secureSaslProperties(broker, keyStore, password))
    try assertEquals(admin.describeMetadataQuorum().quorumInfo().get(10, TimeUnit.SECONDS).leaderId(), 1)
    finally admin.close(Duration.ofSeconds(5))

  private def secureSaslProperties(broker: KafkaBroker, keyStore: java.nio.file.Path, password: String): Properties =
    val properties = Properties()
    properties.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, broker.bootstrapServers)
    properties.put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, "3000")
    properties.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, "3000")
    properties.put(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, "SASL_SSL")
    properties.put(SaslConfigs.SASL_MECHANISM, "PLAIN")
    properties.put(
      SaslConfigs.SASL_JAAS_CONFIG,
      s"org.apache.kafka.common.security.plain.PlainLoginModule required username=\"alice\" password=\"$password\";"
    )
    properties.put(SslConfigs.SSL_TRUSTSTORE_LOCATION_CONFIG, keyStore.toString)
    properties.put(SslConfigs.SSL_TRUSTSTORE_PASSWORD_CONFIG, SecurityTestSupport.StorePassword)
    properties.put(SslConfigs.SSL_TRUSTSTORE_TYPE_CONFIG, "PKCS12")
    properties
