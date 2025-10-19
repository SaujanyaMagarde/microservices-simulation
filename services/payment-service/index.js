import express from "express";
import cors from "cors";
import { Kafka } from "kafkajs";
const app = express();

app.use(cors({
    origin : "http://localhost:3000"
}))
app.use(express.json());

const kafka = new Kafka({
    clientId :"payment-service",
    brokers: ["localhost:9094","localhost:9095","localhost:9096"],
});
const producer = kafka.producer();

const connectTokafka = async ()=>{
    try{
        await producer.connect();
        console.log("producer");
    }catch(err){
        console.log("error while connecting to kafka");
    }
}


app.post("/payment-service",async(req,res)=>{
    const {cart}=  req.body;
    const userId = "123";
    //assume user isverified
    //do payment service 
    console.log("api endpoint hits");
    //kafka

    await producer.send({
        topic : "payment-successful",
        messages:[{value : JSON.stringify({userId,cart})}],
    })

    console.log("payment successful");

    return res.status(200).send("pay success");
})

app.use((err,req,res,next)=>{
    res.status(err.status|| 500 ).send(err.message);
})

app.listen(8000,()=>{
    connectTokafka();
    console.log("payment service running on port 8000");
})