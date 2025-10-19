import { Kafka } from "kafkajs";

const kafka = new Kafka({
  clientId: "analytic-service",
  brokers: ["localhost:9094"],  // matches your advertised listener
});

const consumer = kafka.consumer({ groupId: "analytic-service" });

const run = async () => {
  try {
    await consumer.connect();
    await consumer.subscribe({
      topics: ["payment-successful","order-successful","email-successful"],
      fromBeginning: true,
    });

    await consumer.run({
      eachMessage: async ({ topic, partition, message }) => {
        if(topic == "payment-successful"){
          const value = message.value.toString();
          const { userId, cart } = JSON.parse(value);
  
          const total = cart.reduce((acc, item) => acc + item.price, 0);
  
          console.log(`Analytic consumer: User ${userId} paid ${total}`);
        }
        else if(topic == "order-successful"){
          const value = message.value.toString();
          const { userId, orderId } = JSON.parse(value);
  
          console.log(`Analytic consumer: User ${userId} ordered ${orderId}`);
        }
        else if(topic == "email-successful"){
          const value = message.value.toString();
          const { userId, emailId } = JSON.parse(value);
  
          console.log(`Analytic consumer: User ${userId} get email ${emailId}`);
        }
      },
    });
  } catch (error) {
    console.error("Consumer error:", error);
  }
};

run(); // <-- don't forget to call it
