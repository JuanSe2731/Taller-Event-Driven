const amqp = require("amqplib");

const RABBITMQ_HOST = process.env.RABBITMQ_HOST || "rabbitmq";
const RABBITMQ_PORT = process.env.RABBITMQ_PORT || "5672";
const RABBITMQ_USER = process.env.RABBITMQ_USER || "guest";
const RABBITMQ_PASS = process.env.RABBITMQ_PASS || "guest";

const EXCHANGE = process.env.EXCHANGE || "events.topic";
const QUEUE = process.env.QUEUE || "q.metrics";

async function main() {
  const url = `amqp://${RABBITMQ_USER}:${RABBITMQ_PASS}@${RABBITMQ_HOST}:${RABBITMQ_PORT}`;
  while (true) {
    try {
      const conn = await amqp.connect(url);
      const ch = await conn.createChannel();

      await ch.assertExchange(EXCHANGE, "topic", { durable: true });
      await ch.assertQueue(QUEUE, { durable: true });

      await ch.bindQueue(QUEUE, EXCHANGE, "event.gamma");

      ch.prefetch(10);

      console.log(`[consumer-metrics] waiting messages in ${QUEUE} (gamma)`);

      ch.consume(
        QUEUE,
        (msg) => {
          if (!msg) return;
          const body = msg.content.toString("utf8");
          // En un caso real aquí actualizarías métricas; por ahora solo imprimimos
          console.log(`[consumer-metrics] metric event: ${body}`);
          ch.ack(msg);
        },
        { noAck: false }
      );

      return;
    } catch (err) {
      console.error(`[consumer-metrics] error: ${err}. retrying in 3s...`);
      await new Promise((r) => setTimeout(r, 3000));
    }
  }
}

main();
