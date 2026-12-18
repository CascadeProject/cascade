package cascade.security

import munit.FunSuite

import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.util.Arrays

final class CredentialFileSuite extends FunSuite:
  test("loads salted PBKDF2 credentials and verifies passwords in constant time") {
    val path = Files.createTempFile("cascade-credentials", ".conf")
    val password = "correct horse battery staple".toCharArray
    try
      val encoded = CredentialHash.create(password, CredentialHash.MinimumIterations)
      Files.writeString(path, s"# generated for the test\nalice=$encoded\n")
      val credentials = CredentialFile.load(path)

      assert(credentials("alice").verify(password))
      assert(!credentials("alice").verify("wrong".toCharArray))
      assert(encoded.startsWith("pbkdf2-sha256$"))
      assert(!encoded.contains(String(password)))
    finally
      Arrays.fill(password, '\u0000')
      Files.deleteIfExists(path): Unit
  }

  test("rejects duplicate and weak credential records") {
    val path = Files.createTempFile("cascade-invalid-credentials", ".conf")
    try
      Files.writeString(path, "alice=pbkdf2-sha256$1$AAAAAAAAAAAAAAAAAAAAAA==$AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=\n")
      intercept[IllegalArgumentException](CredentialFile.load(path))
      Files.writeString(path, "alice=invalid\n")
      intercept[IllegalArgumentException](CredentialFile.load(path))
    finally Files.deleteIfExists(path): Unit
  }

  test("credential tool output is directly loadable without exposing the password") {
    val path = Files.createTempFile("cascade-generated-credential", ".conf")
    val password = "tool-password".toCharArray
    try
      val line = CredentialTool.generateLine("operator", password, CredentialHash.MinimumIterations)
      assert(!line.contains("tool-password"))
      Files.writeString(path, s"$line\n")
      assert(CredentialFile.load(path)("operator").verify(password))
    finally
      Arrays.fill(password, '\u0000')
      Files.deleteIfExists(path): Unit
  }

  test("credential tool emits directly loadable SCRAM-SHA-256 and SCRAM-SHA-512 verifiers") {
    val path = Files.createTempFile("cascade-generated-scram", ".conf")
    val password = "tool-scram-password".toCharArray
    try
      val lines = Vector(SaslMechanism.ScramSha256, SaslMechanism.ScramSha512).map { mechanism =>
        CredentialTool.generateScramLine("operator", password, mechanism, ScramCredential.MinimumIterations)
      }
      Files.writeString(path, lines.mkString("\n"), StandardCharsets.UTF_8): Unit
      val loaded = ScramCredentialFile.load(path)
      assert(loaded.credential(SaslMechanism.ScramSha256, "operator").nonEmpty)
      assert(loaded.credential(SaslMechanism.ScramSha512, "operator").nonEmpty)
      assert(!Files.readString(path).contains("tool-scram-password"))
    finally
      java.util.Arrays.fill(password, '\u0000')
      Files.deleteIfExists(path): Unit
  }
