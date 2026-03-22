package kakafka
import zio.ZLayer
import zio.kafka.consumer.ConsumerSettings
import zio.kafka.consumer.Consumer
import zio._
import zio.kafka.consumer.Subscription
import zio.kafka.serde.Serde

object KafkaConsumerService {

  def live(groupId: String): ZLayer[Any, Throwable, Consumer] = {

    val settings = ConsumerSettings(List("localhost:9092")).withGroupId(groupId)
    ZLayer.scoped(Consumer.make(settings))
  }

  def consume(groupId: String, topic: String): ZIO[Any, Throwable, Unit] = ZIO.scoped {
    for {
      consumer <-
        Consumer.make(
          ConsumerSettings(List("localhost:9092"))
            .withGroupId(groupId)
        )
      _ <- consumer
        .plainStream(Subscription.topics(topic), Serde.string, Serde.string)
        .tap(r => Console.printLine(r.value))
        .map(_.offset)
        .aggregateAsync(Consumer.offsetBatches)
        .mapZIO(_.commit)
        .runDrain
    } yield ()
  }
}
