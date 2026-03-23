import { Kafka } from "kafkajs";

const kafka = new Kafka({
    clientId: "email-service",
    brokers: ["localhost:9094"],
});

const producer = kafka.producer()
const consumer = kafka.consumer({ groupId: "email-service" });

const run = async () => {
    try {
        await producer.connect();
        await consumer.connect();

        await consumer.subscribe({
            topic: "payment-successful",
            fromBeginning: true,
        });

        await consumer.run({
            eachMessage: async ({ topic, partition, message }) => {
                const value = message.value.toString();
                const { userId, orderId } = JSON.parse(value);

                //console.log(``);
                //TODO: Create Email
                const dummyEmailId = "123132";
                console.log(`Email consumer: Email sent to user ${userId}`)

                await producer.send({
                    topic:  "email-successful",
                    messages:[
                        {value: JSON.stringify({userId,emailId: dummyEmailId})},
                    ],
                });
            },
        });
    } catch (err) {
        console.log(err);
    }
};

run();