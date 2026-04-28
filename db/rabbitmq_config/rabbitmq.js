const amqp = require('amqplib');

let channel = null;
let connection = null;

async function connectRabbitMQ() {
    try {
        const rabbitmqUrl = process.env.RABBITMQ_URL || 'amqp://admin:admin123@localhost:5672';
        
        connection = await amqp.connect(rabbitmqUrl);
        console.log('✓ RabbitMQ connection established');
        
        channel = await connection.createChannel();
        console.log('✓ RabbitMQ channel created');
        
        // Assert queue exists (create if doesn't exist)
        await channel.assertQueue('order_processing', {
            durable: true, // Queue survives broker restart
        });
        console.log('✓ Queue "order_processing" ready');
        
        // Handle connection errors
        connection.on('error', (err) => {
            console.error('RabbitMQ connection error:', err);
        });
        
        connection.on('close', () => {
            console.log('RabbitMQ connection closed');
        });
        
        return channel;
        
    } catch (error) {
        console.error('Failed to connect to RabbitMQ:', error);
        throw error;
    }
}

function getChannel() {
    if (!channel) {
        throw new Error('RabbitMQ channel not initialized. Call connectRabbitMQ() first.');
    }
    return channel;
}

// Graceful shutdown
async function closeRabbitMQ() {
    try {
        if (channel) await channel.close();
        if (connection) await connection.close();
        console.log('✓ RabbitMQ connection closed gracefully');
    } catch (error) {
        console.error('Error closing RabbitMQ:', error);
    }
}

module.exports = { 
    connectRabbitMQ, 
    getChannel, 
    closeRabbitMQ 
};