const express = require('express');
const http = require('http');
const socketIO = require('socket.io');
const cors = require('cors');

const app = express();
const server = http.createServer(app);
const io = socketIO(server, {
    cors: {
        origin: "*",
        methods: ["GET", "POST"]
    }
});

app.use(cors());
app.use(express.json());

// База данных в памяти (для продакшена используй MongoDB/PostgreSQL)
const users = new Map(); // username -> { socketId, online, lastSeen }
const messages = new Map(); // messageId -> { from, to, text, timestamp, delivered, read }
const userMessages = new Map(); // username -> [messageIds]

// REST API
app.get('/', (req, res) => {
    res.json({ 
        status: 'online',
        users: users.size,
        messages: messages.size,
        timestamp: new Date().toISOString()
    });
});

app.get('/api/users', (req, res) => {
    const userList = Array.from(users.entries()).map(([username, data]) => ({
        username,
        online: data.online,
        lastSeen: data.lastSeen
    }));
    res.json(userList);
});

app.get('/api/messages/:username', (req, res) => {
    const username = req.params.username;
    const userMsgs = userMessages.get(username) || [];
    const msgs = userMsgs.map(id => messages.get(id)).filter(m => m);
    res.json(msgs);
});

// Socket.IO
io.on('connection', (socket) => {
    console.log(`[${new Date().toISOString()}] New connection: ${socket.id}`);
    
    // Регистрация пользователя
    socket.on('register', (username) => {
        console.log(`[${new Date().toISOString()}] User registered: ${username}`);
        
        // Сохраняем пользователя
        users.set(username, {
            socketId: socket.id,
            online: true,
            lastSeen: new Date().toISOString()
        });
        
        // Сохраняем username в socket
        socket.username = username;
        
        // Отправляем подтверждение
        socket.emit('registered', { 
            username,
            timestamp: new Date().toISOString()
        });
        
        // Отправляем список онлайн пользователей всем
        broadcastUserList();
        
        // Отправляем непрочитанные сообщения
        const userMsgs = userMessages.get(username) || [];
        const unreadMessages = userMsgs
            .map(id => messages.get(id))
            .filter(m => m && m.to === username && !m.delivered);
        
        unreadMessages.forEach(msg => {
            socket.emit('message', msg);
            msg.delivered = true;
        });
    });
    
    // Отправка сообщения
    socket.on('message', (data) => {
        const { to, text, from } = data;
        
        console.log(`[${new Date().toISOString()}] Message: ${from} -> ${to}: ${text.substring(0, 50)}`);
        
        // Создаем сообщение
        const messageId = `${Date.now()}_${Math.random().toString(36).substr(2, 9)}`;
        const message = {
            id: messageId,
            from,
            to,
            text,
            timestamp: new Date().toISOString(),
            delivered: false,
            read: false
        };
        
        // Сохраняем сообщение
        messages.set(messageId, message);
        
        // Добавляем в список сообщений отправителя
        if (!userMessages.has(from)) {
            userMessages.set(from, []);
        }
        userMessages.get(from).push(messageId);
        
        // Добавляем в список сообщений получателя
        if (!userMessages.has(to)) {
            userMessages.set(to, []);
        }
        userMessages.get(to).push(messageId);
        
        // Отправляем получателю если онлайн
        const recipient = users.get(to);
        if (recipient && recipient.online) {
            io.to(recipient.socketId).emit('message', message);
            message.delivered = true;
        }
        
        // Подтверждение отправителю
        socket.emit('message_sent', {
            messageId,
            timestamp: message.timestamp,
            delivered: message.delivered
        });
    });
    
    // Статус "печатает"
    socket.on('typing', (data) => {
        const { to } = data;
        const recipient = users.get(to);
        if (recipient && recipient.online) {
            io.to(recipient.socketId).emit('typing', {
                from: socket.username
            });
        }
    });
    
    // Прочитано
    socket.on('read', (data) => {
        const { messageId } = data;
        const message = messages.get(messageId);
        if (message) {
            message.read = true;
            
            // Уведомляем отправителя
            const sender = users.get(message.from);
            if (sender && sender.online) {
                io.to(sender.socketId).emit('message_read', {
                    messageId,
                    by: socket.username
                });
            }
        }
    });
    
    // Получение истории
    socket.on('get_history', (data) => {
        const { with: otherUser, limit = 50 } = data;
        const username = socket.username;
        
        if (!username) return;
        
        const userMsgs = userMessages.get(username) || [];
        const history = userMsgs
            .map(id => messages.get(id))
            .filter(m => m && ((m.from === username && m.to === otherUser) || 
                              (m.from === otherUser && m.to === username)))
            .sort((a, b) => new Date(a.timestamp) - new Date(b.timestamp))
            .slice(-limit);
        
        socket.emit('history', {
            with: otherUser,
            messages: history
        });
    });
    
    // Отключение
    socket.on('disconnect', () => {
        console.log(`[${new Date().toISOString()}] Disconnected: ${socket.id}`);
        
        if (socket.username) {
            const user = users.get(socket.username);
            if (user) {
                user.online = false;
                user.lastSeen = new Date().toISOString();
            }
            
            // Обновляем список пользователей
            broadcastUserList();
        }
    });
});

// Отправка списка пользователей всем
function broadcastUserList() {
    const userList = Array.from(users.entries())
        .filter(([_, data]) => data.online)
        .map(([username, _]) => username);
    
    io.emit('userList', userList);
}

// Очистка старых сообщений (каждый час)
setInterval(() => {
    const oneWeekAgo = Date.now() - (7 * 24 * 60 * 60 * 1000);
    
    for (const [id, msg] of messages.entries()) {
        if (new Date(msg.timestamp).getTime() < oneWeekAgo) {
            messages.delete(id);
        }
    }
    
    console.log(`[${new Date().toISOString()}] Cleanup: ${messages.size} messages remaining`);
}, 60 * 60 * 1000);

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => {
    console.log(`
╔══════════════════════════════════════════════════════════════╗
║                                                              ║
║          🔒 ANONYMOUS MESSENGER SERVER 🔒                    ║
║                                                              ║
╚══════════════════════════════════════════════════════════════╝

Server running on port ${PORT}
Time: ${new Date().toISOString()}

Ready to accept connections!
    `);
});
