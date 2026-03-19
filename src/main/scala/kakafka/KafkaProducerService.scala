package kakafka

import zio._
import zio.kafka.producer.{Producer, ProducerSettings}
import zio.kafka.serde.Serde
import magnolia1.Monadic.Ops

object KafkaProducerService {
  def live: ZLayer[Any, Throwable, Producer] = {
    val r = Producer.make(ProducerSettings(List("localhost:9092")))
    ZLayer.scoped(r)
  }

  def produce(
      topic: String,
      key: String,
      value: String
  ): ZIO[Producer, Throwable, Unit] =
    for {
      producer <- ZIO.service[Producer]
      _ <- producer.produce(topic, key, value, Serde.string, Serde.string)
    } yield ()
}
