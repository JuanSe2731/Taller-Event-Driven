const amqp = require("amqplib");

const RABBITMQ_HOST = process.env.RABBITMQ_HOST || "rabbitmq";
const RABBITMQ_PORT = process.env.RABBITMQ_PORT || "5672";
const RABBITMQ_USER = process.env.RABBITMQ_USER || "guest";
const RABBITMQ_PASS = process.env.RABBITMQ_PASS || "guest";

const EXCHANGE = process.env.EXCHANGE || "events.topic";
const QUEUE = process.env.QUEUE || "q.logger";

async function main() {
  const url = `amqp://${RABBITMQ_USER}:${RABBITMQ_PASS}@${RABBITMQ_HOST}:${RABBITMQ_PORT}`;
  while (true) {
    try {
      const conn = await amqp.connect(url);
      const ch = await conn.createChannel();

      await ch.assertExchange(EXCHANGE, "topic", { durable: true });
      await ch.assertQueue(QUEUE, { durable: true });

      // Bind para recibir todo lo que empiece con "event."
      await ch.bindQueue(QUEUE, EXCHANGE, "event.*");

      ch.prefetch(10);

      console.log(`[consumer-logger] waiting messages in ${QUEUE} (event.*)`);

      ch.consume(
        QUEUE,
        async (msg) => {
          if (!msg) return;
          const body = msg.content.toString("utf8");
          console.log(`[consumer-logger] got: ${body}`);
          ch.ack(msg);
        },
        { noAck: false }
      );

      // Si se cae la conexión, amqplib lanza error; dejamos el loop para reconectar
      return;
    } catch (err) {
      console.error(`[consumer-logger] error: ${err}. retrying in 3s...`);
      await new Promise((r) => setTimeout(r, 3000));
    }
  }
}

main();
