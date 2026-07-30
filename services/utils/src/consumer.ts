import { Kafka } from "kafkajs";
import { Resend } from "resend";
import dotenv from "dotenv";
import fs from "fs";

dotenv.config();
const resend = new Resend(process.env.RESEND_API_KEY);

export const startSendMailConsumer = async () => {
  try {
   const isAiven =
  process.env.Kafka_Broker &&
  !process.env.Kafka_Broker.includes("localhost");

const kafka = new Kafka({
  clientId: "utils-service",
  brokers: [process.env.Kafka_Broker || "localhost:9092"],

  ...(isAiven && {
    ssl: {
      rejectUnauthorized: true,
      ca: [fs.readFileSync("ca.pem", "utf8")],
    },
    sasl: {
      mechanism: "scram-sha-256",
      username: process.env.Kafka_Key!,
      password: process.env.Kafka_Secret!,
    },
  }),
});

    const consumer = kafka.consumer({ groupId: "mail-service-group" });

    await consumer.connect();

    const topicName = "send-mail";

    await consumer.subscribe({ topic: topicName, fromBeginning: false });

    console.log("✅ Mail service consumer started, listening for sending mail");

    await consumer.run({
      eachMessage: async ({ topic, partition, message }) => {
        try {
          const { to, subject, html } = JSON.parse(
            message.value?.toString() || "{}"
          );

          const { data, error } = await resend.emails.send({
  from: "HireHeaven <onboarding@resend.dev>",
  to,
  subject,
  html,
});

if (error) {
  throw error;
}

console.log(`Mail has been sent to ${to}`, data);
        } catch (error) {
          console.log("Failed to send mail", error);
        }
      },
    });
  } catch (error) {
    console.log("failed to start kafka consumer", error);
  }
};
