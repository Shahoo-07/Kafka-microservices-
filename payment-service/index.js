
//make topics in kafa ui - strart from here
import express from "express";
import cors from "cors"

const app = express();

app.use(cors({
    origin:"http://localhost:3000"
}))

app.use(express.json());

import {Kafka} from "kafkajs";

const kafka = new Kafka({
    clientId: "payment-service",
    brokers: ["localhost:9094"],
});

const producer = kafka.producer();

const connectTokafka = async () =>{
    try{
        await producer.connect()
        console.log("Producer connected");

    }catch(err){
        console.log("Error connecting to Kafka",err)
    }
}

app.post("/payment-service",async(req,res) =>{
    const {cart } = req.body;
    const userId = "123";

    console.log("API endpoint hit ")

    await producer.send({
        topic: "payment-successful",
        messages:[{value: JSON.stringify({userId, cart })}],
    })

    return res.status(200).send("payment successfull")
})

app.use((err,req,res,next) =>{
    res.status(err.status || 500).send(err.message)
} )

app.listen(8000,()=>{
    connectTokafka();
    console.log("payment service is running on port 8000");
})