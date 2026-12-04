const amqp = require("amqplib");

const RABBITMQ_URL = process.env.RABBITMQ_URL;
const QUEUE_NAME = process.env.RABBITMQ_QUEUE || "notificacoes.enviar";
const TEMPO_PROCESSAMENTO_MS = Number(process.env.TEMPO_PROCESSAMENTO_MS || 2000);
const TAXA_FALHA_SIMULADA = Number(process.env.TAXA_FALHA_SIMULADA || 0);

if (!RABBITMQ_URL) {
  console.error(JSON.stringify({ level: "error", service: "servico-b", msg: "RABBITMQ_URL obrigatoria" }));
  process.exit(1);
}

let connection = null;
let channel = null;

function log(level, payload) {
  console.log(JSON.stringify({ timestamp: new Date().toISOString(), level, service: "servico-b", ...payload }));
}

function aguardar(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function processarMensagem(msg) {
  if (!msg) return;

  let evento;
  try {
    evento = JSON.parse(msg.content.toString());
  } catch (err) {
    log("error", { msg: "JSON invalido descartado da fila", error: err.message });
    channel.nack(msg, false, false);
    return;
  }

  const { id, requestId, destinatario, canal } = evento;
  log("info", { requestId, notificacaoId: id, destinatario, canal, msg: "Iniciando processamento da notificacao" });

  await aguardar(TEMPO_PROCESSAMENTO_MS);

  if (Math.random() < TAXA_FALHA_SIMULADA) {
    log("error", { requestId, notificacaoId: id, status: "FALHA", msg: "Falha simulada no envio" });
    channel.nack(msg, false, false);
    return;
  }

  log("info", { requestId, notificacaoId: id, status: "ENVIADA", msg: "Notificacao enviada com sucesso" });
  channel.ack(msg);
}

async function iniciarWorker() {
  while (!channel) {
    try {
      const conn = await amqp.connect(RABBITMQ_URL);
      conn.on("close", () => {
        log("warn", { msg: "Conexao RabbitMQ encerrada, reconectando..." });
        channel = null;
        connection = null;
        setTimeout(iniciarWorker, 3000);
      });
      conn.on("error", (err) => {
        log("error", { msg: "Erro na conexao RabbitMQ", error: err.message });
      });

      const ch = await conn.createChannel();
      await ch.assertQueue(QUEUE_NAME, { durable: true });
      await ch.prefetch(1);

      connection = conn;
      channel = ch;

      log("info", { msg: "Worker conectado e aguardando mensagens", queue: QUEUE_NAME });
      await ch.consume(QUEUE_NAME, processarMensagem, { noAck: false });
    } catch (err) {
      log("warn", { msg: "Aguardando RabbitMQ para iniciar worker...", error: err.message });
      await aguardar(3000);
    }
  }
}

iniciarWorker();

process.on("SIGTERM", async () => {
  log("info", { msg: "SIGTERM recebido, encerrando Worker" });
  try {
    if (channel) await channel.close();
    if (connection) await connection.close();
  } finally {
    process.exit(0);
  }
});
