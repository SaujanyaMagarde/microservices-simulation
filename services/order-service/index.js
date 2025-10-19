import { Kafka } from "kafkajs";

const kafka = new Kafka({
  clientId: "order-service",
  brokers: ["localhost:9094","localhost:9095","localhost:9096"],  // matches your advertised listener
});

const consumer = kafka.consumer({ groupId: "order-service" });
const producer = kafka.producer();
const run = async () => {
  try {
    await consumer.connect();
    await producer.connect();
    await consumer.subscribe({
      topic: "payment-successful",
      fromBeginning: true,
    });


    await consumer.run({
      eachMessage: async ({ topic, partition, message }) => {
        const value = message.value.toString();
        const { userId, cart } = JSON.parse(value);

        console.log(`successfull order placed for user ${userId}`);
        const dummy = "1234556";
        await producer.send({
          topic : "order-successful",
          messages:[{value : JSON.stringify({userId,orderId:dummy})}],
        })
      },
    });


  } catch (error) {
    console.error("Consumer error:", error);
  }
};

run(); // <-- don't forget to call it
