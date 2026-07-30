import { Kafka } from "kafkajs";
import nodemailer from "nodemailer";
import dotenv from "dotenv";
import fs from "fs";

dotenv.config();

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

          const transporter = nodemailer.createTransport({
            host: "smtp.gmail.com",
            port: 465,
            secure: true,
            auth: {
              user: process.env.SMTP_USER,
              pass: process.env.SMTP_PASS,
            },
          });

          await transporter.sendMail({
            from: "Hireheaven <no-reply>",
            to,
            subject,
            html,
          });

          console.log(`Mail has been sent to ${to}`);
        } catch (error) {
          console.log("Failed to send mail", error);
        }
      },
    });
  } catch (error) {
    console.log("failed to start kafka consumer", error);
  }
};
