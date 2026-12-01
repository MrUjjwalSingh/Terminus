import { io } from 'socket.io-client';

const SERVER_URL = 'http://localhost:4000';
let confirmedCount = 0;

function createRider(userId, payload, acceptDelayMs) {
    const socket = io(SERVER_URL, {
        auth: { testUserId: userId }
    });

    socket.on('connect', () => {
        console.log(`[${userId}] Connected (${socket.id}). Joining pool...`);
        socket.emit('find-pool', payload);
    });

    socket.on('connect_error', (err) => {
        console.error(`[${userId}] Connection failed:`, err.message);
    });

    socket.on('pool-joined', (data) => {
        console.log(`[${userId}] Pool joined:`, data);
    });

    socket.on('match_found', (data) => {
        console.log(`[${userId}] MATCH FOUND:`, {
            matchId: data.matchId,
            yourSplit: data.yourSplit,
            saved: data.saved
        });

        // Stagger acceptance so we can observe waiting_for_partner -> matchConfirmed
        setTimeout(() => {
            console.log(`[${userId}] Sending accept_match...`);
            socket.emit('accept_match', { matchId: data.matchId });
        }, acceptDelayMs);
    });

    socket.on('waiting_for_partner', (data) => {
        console.log(`[${userId}] Waiting:`, data.message);
    });

    socket.on('matchConfirmed', (data) => {
        console.log(`[${userId}] MATCH CONFIRMED:`, data);
        confirmedCount++;

        if (confirmedCount === 2) {
            console.log('\nEnd-to-end test passed!');
            process.exit(0);
        }
    });

    socket.on('match_expired', (data) => {
        console.log(`[${userId}] Match expired:`, data);
    });

    return socket;
}

// Rider A: Solo passenger at Chennai Airport Terminal 1
createRider('test-user-A', {
    pickupLat: 12.9941,
    pickupLng: 80.1709,
    destLat: 12.9010,
    destLng: 80.2279,
    partySize: 1,
    preferedVehicle: 'Mini', // Matches the spelling in server.js
    baselineFare: 450
}, 500); // Accepts after 0.5s

// Rider B: Group of 2 standing ~150m away, heading to the same area
createRider('test-user-B', {
    pickupLat: 12.9950,
    pickupLng: 80.1715,
    destLat: 12.9025,
    destLng: 80.2285,
    partySize: 2,
    preferedVehicle: 'Mini',
    baselineFare: 420
}, 2500); // Accepts after 2.5s