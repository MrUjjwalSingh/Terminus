import express from "express";
import http from "http";
import {Server} from "socket.io";
import { redisClient,connectRedis } from "./src/config/redis.js";
import { socketAuthMiddleware } from "./src/middleware/auth.js";
import { startMatchmaker } from "./src/workers/matchmaker.js";
import { saveConfirmedMatch } from "./src/services/matchService.js";
import dotenv from 'dotenv';
import geohash from 'ngeohash';

dotenv.config();
const app = express();

//Wrap express with the raw HTTP server
const server = http.createServer(app);

//Initialise Socket.io with cors , here the Server is the whole WebSocketManager which looks for incoming and outgoing and other socket connection req
const io = new Server(server , {
    cors : {
        origin: "http://localhost:3000",  //frontend port
        methods: ['GET' , 'POST']
    }
})

app.get('/' , (req,res)=>{
    res.send("Cab Pool(Terminus) backend is live");
})


const userSocketMap = new Map();

//Applying the middleware 
io.use(socketAuthMiddleware);

//Listen for web socket connection
io.on('connection',(socket)=>{ //here we create the connection and store the returning socket connection to socket variable 
    const userId = socket.userId;   //Grab the verified userId from the supabase

    //Add the connection to the map
    userSocketMap.set(userId , socket.id);
    console.log(`user ${userId} connected , Map size : ${userSocketMap.size}`);


    socket.on('find-pool' , async(data)=>{
        //The frontend sends the data object to the backend using the emit to find-pool and we deconstruct it to access it here
        const {pickupLng , pickupLat , destLng , destLat , partySize , preferedVehicle , baselineFare} = data;

        if(!pickupLng || !pickupLat || !destLng || !destLat){
            return socket.emit("Error ", " Missing Location coordinates");
        }

        if(!partySize || !preferedVehicle || !baselineFare){
            return socket.emit("Error" , "Missing required pool parameters");
        }
        
        try {
            // 1. Generate the Destination Hotspot (Precision 5 = ~4.9km grid)
            //Everyone inside this 5 km hotspot gets dropped inside the same bucket for pool matching
            const destHotspot = geohash.encode(destLat , destLng ,5);
            const queueKey = `queue:${destHotspot}`;

            //2.Adding the nearby users who want to go to the same hotspots 
            await redisClient.geoAdd(queueKey,{
                longitude : pickupLng,
                latitude : pickupLat,
                member : userId
            })

            //adding the hotspot to active hotspot's set 
            await redisClient.sAdd('active_queues' , queueKey);

            //3.Storing the user constraints i.e their metadata
            const userRequestKey = `request:${userId}`;
            await redisClient.hSet(userRequestKey , {
                party_size : partySize.toString(),
                preferred_vehicle : preferedVehicle,
                baseline_fare : baselineFare.toString(),
                pickup_lng : pickupLng.toString(),
                pickup_lat : pickupLat.toString(),
                dest_lng : destLng.toString(),
                dest_lat : destLat.toString()
            })

            //an expiry of 10 minutes if the user closes the app
            await redisClient.expire(userRequestKey , 600);

            console.log(`User ${userId} joined the hotspot ${destHotspot}`);
            socket.emit('pool-joined' , {status:'waiting' , queue:queueKey});

        } catch (error) {
            console.error("Redis intake error:",error);
            socket.emit("error","Failed to join matching pool");
        }
    })


    socket.on('accept_match' , async({matchId})=>{

        const matchKey = `match:${matchId}`;
        const match = await redisClient.hGetAll(matchKey);

        //1.Expired or already cancelled
        if(!match || Object.keys(match).length === 0){
            socket.emit('match_expired' , {matchId , message:'Match expired or cancelled'});
            return;
        }

        //2. Else mark the user as accepted
        let isUser = false;
        if(userId === match.userA){
            isUser = true;
            await redisClient.hSet(matchKey , 'statusA' , 'accepted');
        }
        else if(userId === match.userB){
            await redisClient.hSet(matchKey , 'statusB' , 'accepted');
        }
        else{
            return ;
        }

        //3.Re reading whether both users have accepted 
        const updatedMatch = await redisClient.hGetAll(matchKey);
        try {
            if(updatedMatch.statusA === 'accepted' && updatedMatch.statusB === 'accepted'){
                const deleted = await redisClient.del(matchKey);
                if(deleted === 0){
                    return ;
                }

                const reqA = await redisClient.hGetAll(`request:${match.userA}`);//here we only take reqA and we use the userB from its partner being matched

                //calling the savedConfirmedMatch function to save the details inside the supabase
                const savedMatch = await saveConfirmedMatch({matchId , match : updatedMatch , reqA})
                console.log(`Match ${savedMatch.id} is saved to supabase`);

                await redisClient.del(`request:${match.userA}`);
                await redisClient.del(`request:${match.userB}`);
                await redisClient.zRem('pending_matches' , matchId );
                const socketIdA = userSocketMap.get(match.userA);
                const socketIdB = userSocketMap.get(match.userB);

                const roomName = `match:${matchId}`;//this is the room in which both users can communicate after getting matched

                if(socketIdA){
                    io.in(socketIdA).socketsJoin(roomName);
                    io.to(socketIdA).emit('matchConfirmed' , {matchId , partnerId : match.userB ,   yourSplit: Number(match.finalBillA)});
                }

                if(socketIdB){
                    io.in(socketIdB).socketsJoin(roomName);
                    io.to(socketIdB).emit('matchConfirmed' , {matchId , partnerId : match.userA ,   yourSplit: Number(match.finalBillB)});
                }
                console.log(`Match ${matchId} CONFIRMED between ${match.userA} and ${match.userB}`);
            }
            else{
                socket.emit('waiting_for_partner' , {matchId , message: 'Accepted , waiting for your co-rider'});
            }
        } catch (error) {
            console.error('Error in accept_match:', error);
        }
        
    })

    socket.on('reject_match', async({matchId })=>{
        try {
            const matchKey = `match:${matchId}`;
            const match = await redisClient.hGetAll(matchKey);
            
            if(!match || Object.keys(match).length === 0){
                socket.emit('match_expired' , {matchId , message : 'Match expired or cancelled'});
                return;
            }

            let otherUserId;
            if(userId === match.userA){
                otherUserId = match.userB;
            }
            else if(userId === match.userB){
                otherUserId = match.userA;
            }
            else{
                return;
            }

            //Atomic Lock : only the first user to cancel proceeds ,other one is put in the queue of their respective bin
            const deleted = await redisClient.del(matchKey);
            if(deleted === 0){
                //Both rejected simultaneously , in this case we remove any instance of user from geohash bin , if present due to the replacement done because of another user's cancellation or else it goes on.
                await redisClient.zRem(match.queueKey , userId);
                await redisClient.del(`request:${userId}`);
                socket.emit('match_cancelled', { matchId, message: 'You rejected the match.' });
                return;
            }
            await redisClient.zRem('pending_matches', matchId);
            //Remove the rejecting riders request
            await redisClient.del(`request:${userId}`);

            const otherRequest = await redisClient.hGetAll(`request:${otherUserId}`);
            if(otherRequest && otherRequest.pickup_lat && otherRequest.pickup_lng){
                await redisClient.geoAdd(match.queueKey , {
                    longitude : parseFloat(otherRequest.pickup_lng),
                    latitude : parseFloat(otherRequest.pickup_lat),
                    member : otherUserId
                })
                await redisClient.sAdd('active_queues' , match.queueKey );
            }
        
            socket.emit('match_cancelled' , {matchId , message:'You rejected the match'});

            const otherSocketId = await userSocketMap.get(otherUserId);
            if(otherSocketId){
                io.to(otherSocketId).emit('match_rejected' , {matchId , message:'Your co-rdier rejected the match. You have been placed back in the queue'});
            }
            console.log(`Match ${matchId} REJECTED by ${userId}. Re-queued ${otherUserId} into ${match.queueKey}`);
        } catch (error) {
            console.error('Error in reject_match:', error);
        }
        
    })

    socket.on('send_message' , ({matchId , text})=>{
        const cleanText = text?.trim(); 
        if(!matchId || !cleanText){
            return;
        }
        const roomName = `match:${matchId}`;

        if(!socket.rooms.has(roomName)){
            return socket.emit('error' , {message : 'Not authorised for this match room'});
        }

        io.to(roomName).emit('receive_message' , {
            matchId , 
            senderId : socket.userId ,
            text : cleanText,
            timestamp : new Date.toISOString()
        })
    })

    //Delete the socket instance and its record from the map once the connection is disconnected
    socket.on('disconnect' , ()=>{
        //Remove the entry from the map on disconnect
        userSocketMap.delete(userId);
        console.log(`UserId disconnected ${userId} , Map size : ${userSocketMap.size}`);
    })


})

const PORT = process.env.PORT || 4000;

//Blocking Initialization such that the server only start once the redisClient is initialized
async function startServer(){
    try {
        await connectRedis();  //Boot up redis first
        console.log("Connected to redis client successfully");

        //after the redis is connected we can start the server
        server.listen(PORT , ()=>{
            console.log(`Server connected on port: ${PORT}`);
            //simultaneously start the matchmaker worker to start finding other users for pool
            //Passing the io instance and userSocketMap to the worker
            startMatchmaker(io , userSocketMap);
        })
    } catch (error) {
        console.error("Failed to start the server because Redis failed to connect:",error);
        process.exit(1);  //Kill the process if Redis is dead
    }
}

startServer();