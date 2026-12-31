package tasks.elastic.process

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

class SecureShellEnvironmentTest extends AnyFunSuite with Matchers {

  private def runInShell(script: String): String = {
    val process = new ProcessBuilder("sh", "-c", script)
      .redirectErrorStream(true)
      .start()
    val output = new String(process.getInputStream.readAllBytes(), "UTF-8")
    process.waitFor()
    output
  }

  test("every environment entry is exported to the spawned command") {
    val prefix = SecureShellElasticSupport.environmentPrefix(
      Map("TASKS_A" -> "1", "TASKS_B" -> "2", "TASKS_C" -> "3")
    )
    runInShell(
      prefix + "sh -c 'echo $TASKS_A-$TASKS_B-$TASKS_C'"
    ).trim shouldBe "1-2-3"
  }

  test("values with spaces, quotes and shell metacharacters stay literal") {
    val value = "a b'c\"d $HOME `x` ; e"
    val prefix =
      SecureShellElasticSupport.environmentPrefix(Map("TASKS_V" -> value))
    runInShell(prefix + "printf '%s' \"$TASKS_V\"") shouldBe value
  }

  test("an empty environment adds nothing") {
    SecureShellElasticSupport.environmentPrefix(Map.empty) shouldBe ""
  }

}
