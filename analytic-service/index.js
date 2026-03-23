import { Kafka } from "kafkajs";

const kafka = new Kafka({
    clientId: "analytic-service",
    brokers: ["localhost:9094"],
});

const consumer = kafka.consumer({ groupId: "analytic-service" });

const run = async () => {
    try {
        await consumer.connect();

        await consumer.subscribe({
            topic: "payment-successful",
            fromBeginning: true,
        });

        await consumer.subscribe({
            topic: "order-successful",
            fromBeginning: true,
        });

        await consumer.subscribe({
            topic: "email-successful",
            fromBeginning: true,
        });

        await consumer.run({
            eachMessage: async ({ topic, partition, message }) => {

                switch (topic) {
                    case "payment-successful":
                        {
                            const value = message.value.toString();
                            const { userId, cart } = JSON.parse(value);

                            const total = cart.reduce(
                                (acc, item) => acc + item.price, 0).toFixed(2);

                            console.log(`Analytic consumer: User ${userId} paid ${total}`);
                        }
                        break;

                    case "order-successful":
                        {
                            const value = message.value.toString();
                            const { userId, orderId } = JSON.parse(value);

                            console.log(`Analytic consumer: Order id ${orderId}created for user id ${userId}`);
                        }
                        break;

                    case "email-successful":
                        {
                            const value = message.value.toString();
                            const { userId, emailId } = JSON.parse(value);



                            console.log(`Analytic consumer: Email of id ${emailId} sent to User ${userId}`);
                        }
                    default:
                        break;
                }


            },
        });
    } catch (err) {
        console.log(err);
    }
};

run();