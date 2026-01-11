// server.ts
// Installer : npm install ws @types/ws
// + npm i ts-node@10.9.2
// Lancer : npx ts-node server.ts

import WebSocket, { WebSocketServer } from 'ws';
import { IncomingMessage } from 'http';
import url from 'url';


import { log } from 'console';

const SECRET_TOKEN = 'SECRET_TOKEN_123';
const origin_cors: string[] = ["http://localhost:8080", "https://site.exemple.fr"];
const wss = new WebSocketServer({ port: 8080 });

interface Client {
    ws: WebSocket;
    username?: string;
    first_connection?: boolean; // ajout pour traiter individuellement le param
}

interface BroadcastDataMsg {
    type: string;
    username: string;
    text?: string;
    timestamp?: string;
}

type MsgFromClient = 'message' | 'user_joined' | 'user_left'

const clients = new Set<Client>();
let first_connection: boolean = true;

wss.on('connection', (ws: WebSocket, req: IncomingMessage) => { // * * * * * * le server intercepte la connexion d'1 client
    // gestion des CORS
    const origin = req.headers.origin;
    const host = req.headers.host;
    const conntype = req.headers.connection;
    log("origin : ", origin);
    log("host : ", host);
    log("conntype : ", conntype);

    // if ( !origin || !origin_cors.includes(origin) ) ws.close();      // gestion CORS

    // TODO: Extraire et valider le token depuis query parameters

    const params = url.parse(req.url || '', true).query; // renvoie un objet { token: 'SECRET_TOKEN_123'}
    // si false au lieu de true => renverrait une chaine brute : 'token=SECRET_TOKEN_123'
    // log("query params : ", params);

    const token = params.token as string;

    if (token !== SECRET_TOKEN) {
        ws.close(1008, 'Unauthorized');

        //socket.close([code], [reason]);
        //code est un code de fermeture WebSocket spécial (facultatif)
        //reason est une chaîne de caractères qui décrit la raison de la fermeture (facultatif)
        return;
    }

    const client: Client = { ws }; 
    clients.add(client); // ajout du client connecté
    client.first_connection = true;
    
    // envoi d'un ping pour le forcer à réagir et renvoyer un msg ?
     // Envoyer un ping toutes les 30 secondes
    let cpt_pingCount = 0;
    setInterval(() => {
        ws.send(JSON.stringify({ type: 'ping' }));
        cpt_pingCount++;
        cpt_pingCount%10 && console.log("ping + 10")
    }, 60000);

   
    console.log(`✅ Nouvelle connexion (total: ${clients.size})`);

    // ********************************

    ws.on('message', (data: Buffer) => {
        let broadcastData: string | BroadcastDataMsg = '';
        const message = JSON.parse(data.toString());
        console.log('📩 Message reçu:', message);

        //if (message.type === 'message') {
            // Stocker username
            client.username = message.username;
        //}

        switch (message.type) {
            case 'message':
                broadcastData = {
                    type: 'message',
                    username: message.username,
                    text: message.text,
                    timestamp: new Date().toISOString()
                };
        if (client.first_connection){
            log("Première connexion : broadcasting...");
            broadcast({ type: 'user_joined', username: client.username?.toString() ?? "", })
            setTimeout(() => (client.first_connection = false), 12000)
        } 
                break;
            case 'user_joined':
                broadcastData = {
                    type: 'user_joined',
                    username: client.username?.toString() ?? "",
                }
                break;
            case 'user_left':
                broadcastData = {
                    type: 'user_left',
                    username: client.username?.toString() ?? "",
                }
                break;
            default:
                console.log("Type de message inconnu : ", message.type)
        }

   
        // envoi du broadcast
        broadcast(broadcastData);


    });
const source = new EventSource('/api/stream')

    // **********************************
    // code d'origine

    /*
    ws.on('message', (data: Buffer) => {
        const message = JSON.parse(data.toString());
        console.log('📩 Message reçu:', message);

        if (message.type === 'message') {
            // Stocker username
            client.username = message.username;

            // TODO: Broadcast à tous les clients
            // Ajouter timestamp
            const broadcastData = {
                type: 'message',
                username: message.username,
                text: message.text,
                timestamp: new Date().toISOString()
            };

            broadcast(broadcastData);
        }
    });
*/

    ws.on('close', () => {
        clients.delete(client);
        console.log(`❌ Client déconnecté (total: ${clients.size})`);

        // TODO : Broadcast notification user_left
    });

    ws.on('error', (error) => {
        console.error('Erreur WebSocket:', error);
    });
}); // * * * * * * * * * * * * * * * * * * * * * * * * * * * * * * * * * * * * * * * * * * * * * *fin wss.on(connection....



function handleMsg(type: MsgFromClient) {
    switch (type) {
        case 'message':

    }
}


function broadcast(data: any) {
    const message = JSON.stringify(data);
    console.log("message dans la function broadcast : ", message);
    clients.forEach(client => {
        if (client.ws.readyState === WebSocket.OPEN) {
            // readyState : 4 states : WebSocket.CONNECTING / OPEN / CLOSING / CLOSED
            client.ws.send(message);
        }
    });
}

process.on('SIGINT', () => {
    console.log('Fermeture du serveur...');
    wss.close(() => {
        console.log('Serveur arrêté.');
        process.exit(0);
    });
});


console.log('🚀 Serveur WebSocket démarré sur ws://localhost:8080');