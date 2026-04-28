const amqp = require('amqplib');
const pool = require('../../db/config/database');

async function processOrder(orderData) {
    const { order_id, product_id, quantity } = orderData;
    
    console.log(`⚙️  Processing order ${order_id}...`);
    
    const client = await pool.connect();
    
    try {
        await client.query('BEGIN');
        
        // Simulate payment processing (random 100-2000ms)
        const processingTime = Math.random() * 1900 + 100;
        await new Promise(resolve => setTimeout(resolve, processingTime));
        
        // Simulate 10% failure rate (for testing)
        if (Math.random() < 0.1) {
            throw new Error('Payment gateway timeout');
        }
        
        // Update order status to confirmed
        await client.query(
            `UPDATE orders 
             SET status = 'confirmed', updated_at = NOW()
             WHERE order_id = $1`,
            [order_id]
        );
        
        // Deduct from inventory (move reserved to actual)
        await client.query(
            `UPDATE inventory 
             SET stock_quantity = stock_quantity - $1,
                 reserved_quantity = reserved_quantity - $1,
                 updated_at = NOW()
             WHERE product_id = $2`,
            [quantity, product_id]
        );
        
        // Log success event
        await client.query(
            `INSERT INTO order_events (order_id, event_type, event_data)
             VALUES ($1, 'ORDER_CONFIRMED', $2)`,
            [order_id, JSON.stringify({ 
                status: 'confirmed',
                processing_time_ms: Math.round(processingTime)
            })]
        );
        
        await client.query('COMMIT');
        
        console.log(`✓ Order ${order_id} confirmed (${Math.round(processingTime)}ms)`);
        
    } catch (error) {
        await client.query('ROLLBACK');
        console.error(`✗ Order ${order_id} failed:`, error.message);
        
        // Update order to failed status
        try {
            await client.query(
                `UPDATE orders SET status = 'failed', updated_at = NOW() WHERE order_id = $1`,
                [order_id]
            );
            
            // Release reserved inventory
            await client.query(
                `UPDATE inventory 
                 SET reserved_quantity = reserved_quantity - $1
                 WHERE product_id = $2`,
                [quantity, product_id]
            );
            
            // Log failure event
            await client.query(
                `INSERT INTO order_events (order_id, event_type, event_data)
                 VALUES ($1, 'ORDER_FAILED', $2)`,
                [order_id, JSON.stringify({ error: error.message })]
            );
        } catch (updateError) {
            console.error('Failed to update order status:', updateError);
        }
    } finally {
        client.release();
    }
}

async function startWorker(workerName = 'Worker-1') {
    try {
        const connection = await amqp.connect(
            process.env.RABBITMQ_URL || 'amqp://admin:admin123@localhost:5672'
        );
        
        console.log("✅ Connected to RabbitMQ");

        const channel = await connection.createChannel();
        console.log("✅ Channel created");
        
        await channel.assertQueue('order_processing', { durable: true });
        console.log("✅ Queue asserted: order_processing");
        
        // prefetch: How many messages to process concurrently
        channel.prefetch(5); // Process 5 orders at a time
        
        console.log('');
        console.log('═══════════════════════════════════════════');
        console.log(`🔄 ${workerName} Started`);
        console.log('═══════════════════════════════════════════');
        console.log('Waiting for orders...');
        console.log('');
        
        channel.consume('order_processing', async (msg) => {
            if (msg !== null) {
                try {
                    const orderData = JSON.parse(msg.content.toString());
                    await processOrder(orderData);
                    channel.ack(msg); // Success - remove from queue
                } catch (error) {
                    console.error('Error processing message:', error);
                    // Reject and requeue (will be retried)
                    channel.nack(msg, false, true);
                }
            }
        });
        
        // Graceful shutdown
        process.on('SIGINT', async () => {
            console.log(`\n${workerName} shutting down...`);
            await channel.close();
            await connection.close();
            await pool.end();
            process.exit(0);
        });
        
    } catch (error) {
        console.error('Worker failed to start:', error);
        process.exit(1);
    }
}

// Get worker name from command line or use default
const workerName = process.argv[2] || 'Worker-1';
startWorker(workerName);