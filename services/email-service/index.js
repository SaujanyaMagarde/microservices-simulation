import { Kafka } from "kafkajs";

const kafka = new Kafka({
  clientId: "email-service",
  brokers: ["localhost:9094","localhost:9095","localhost:9096"],  // matches your advertised listener
});

const consumer = kafka.consumer({ groupId: "email-service" });
const producer = kafka.producer();
const run = async () => {
  try {
    await consumer.connect();
    await producer.connect();
    await consumer.subscribe({
      topic: "order-successful",
      fromBeginning: true,
    });


    await consumer.run({
      eachMessage: async ({ topic, partition, message }) => {
        const value = message.value.toString();
        const { userId, orderId } = JSON.parse(value);

        const emailId = "123";

        console.log(`successfull email placed for user ${userId}`);
        await producer.send({
          topic : "email-successful",
          messages:[{value : JSON.stringify({userId,emailId:emailId})}],
        })
      },
    });


  } catch (error) {
    console.error("Consumer error:", error);
  }
};

run(); // <-- don't forget to call it
