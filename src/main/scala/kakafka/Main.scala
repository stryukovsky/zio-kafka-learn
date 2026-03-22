package kakafka
import zio._
import zio.Console._
import zio.http._

object MyApp extends ZIOAppDefault {

  val routes = Routes(
    Method.GET / "write" -> handler { (req: Request) =>
      KafkaProducerService
        .produce("idk", "lol", "also")
        .map(_ => Response.text("✅ Some shit in Kafka!!!")) // Success case
        .catchAll { err =>
          // Error case: Return 500 with a clean message instead of crashing
          ZIO.succeed(
            Response
              .text(s"❌ Failed to send: ${err.getMessage}")
              .status(Status.InternalServerError)
          )
        }
    }
  )

  def exampleWithServers = {
    val s = Server
      .serve(routes.toHttpApp)
      .provide(
        Server.defaultWithPort(8000),
        KafkaProducerService.live,
        KafkaConsumerService.live("idk")
      )

    ZIO.raceFirst(
      s,
      List(
        KafkaConsumerService.consume("ConsumersGroup", "idk"),
        KafkaConsumerService.consume("ConsumersGroup", "idk"),
        KafkaConsumerService.consume("ConsumersGroup", "idk")
      )
    )
  }

  def run = exampleWithServers

  def exampleWithStream = {}

}
