const express = require('express');
const pool = require('../../db/config/database');
const { connectRabbitMQ, getChannel, closeRabbitMQ } = require('../../db/rabbitmq_config/rabbitmq');

const app = express();

// Middleware
app.use(express.json());

// Request logging middleware
app.use((req, res, next) => {
    const timestamp = new Date().toISOString();
    console.log(`[${timestamp}] ${req.method} ${req.path}`);
    next();
});

// ==================== HEALTH CHECK ====================
// ==================== HEALTH CHECK (PRODUCTION-READY) ====================
app.get('/health', async (req, res) => {
    const health = {
        status: 'healthy',
        timestamp: new Date().toISOString(),
        service: 'order-api',
        uptime: process.uptime(),
        checks: {
            database: 'unknown',
            rabbitmq: 'unknown'
        }
    };
    
    let httpStatus = 200;
    
    // Check Database
    try {
        const dbResult = await pool.query('SELECT 1');
        health.checks.database = 'healthy';
    } catch (error) {
        health.checks.database = 'unhealthy';
        health.status = 'degraded';
        httpStatus = 503; // Service Unavailable
        console.error('Health check - Database failed:', error.message);
    }
    
    // Check RabbitMQ
    try {
        const channel = getChannel();
        if (channel) {
            health.checks.rabbitmq = 'healthy';
        } else {
            throw new Error('Channel not initialized');
        }
    } catch (error) {
        health.checks.rabbitmq = 'unhealthy';
        health.status = 'degraded';
        httpStatus = 503;
        console.error('Health check - RabbitMQ failed:', error.message);
    }
    
    res.status(httpStatus).json(health);
});

// ==================== INVENTORY ENDPOINTS ====================

// Get all inventory
app.get('/api/inventory', async (req, res) => {
    try {
        const result = await pool.query(`
            SELECT 
                product_id,
                product_name,
                stock_quantity,
                reserved_quantity,
                (stock_quantity - reserved_quantity) as available_stock,
                price,
                created_at
            FROM inventory 
            ORDER BY product_id
        `);
        
        res.json({
            success: true,
            count: result.rows.length,
            data: result.rows
        });
    } catch (error) {
        console.error('Error fetching inventory:', error);
        res.status(500).json({ 
            success: false,
            error: 'Failed to fetch inventory' 
        });
    }
});

// Get specific product
app.get('/api/inventory/:product_id', async (req, res) => {
    try {
        const result = await pool.query(
            `SELECT 
                product_id,
                product_name,
                stock_quantity,
                reserved_quantity,
                (stock_quantity - reserved_quantity) as available_stock,
                price
             FROM inventory 
             WHERE product_id = $1`,
            [req.params.product_id]
        );
        
        if (result.rows.length === 0) {
            return res.status(404).json({ 
                success: false,
                error: 'Product not found' 
            });
        }
        
        res.json({
            success: true,
            data: result.rows[0]
        });
    } catch (error) {
        console.error('Error fetching product:', error);
        res.status(500).json({ 
            success: false,
            error: 'Failed to fetch product' 
        });
    }
});

// ==================== ORDER ENDPOINTS ====================

// Create new order
app.post('/api/orders', async (req, res) => {
    const startTime = Date.now();
    const { user_id, product_id, quantity } = req.body;
    
    // Input validation
    if (!user_id || !product_id || !quantity) {
        return res.status(400).json({ 
            success: false,
            error: 'Missing required fields: user_id, product_id, quantity' 
        });
    }
    
    if (!Number.isInteger(quantity) || quantity <= 0) {
        return res.status(400).json({ 
            success: false,
            error: 'Quantity must be a positive integer' 
        });
    }
    
    const client = await pool.connect();
    
    try {
        // Start database transaction
        await client.query('BEGIN');
        
        console.log(`[Order] Starting order creation for user ${user_id}, product ${product_id}, qty ${quantity}`);
        
        // 1. Lock and fetch inventory (FOR UPDATE = row-level lock)
        const inventoryResult = await client.query(
            `SELECT 
                product_id, 
                product_name, 
                stock_quantity, 
                reserved_quantity, 
                price 
             FROM inventory 
             WHERE product_id = $1 
             FOR UPDATE`,
            [product_id]
        );
        
        if (inventoryResult.rows.length === 0) {
            throw new Error(`Product ${product_id} not found`);
        }
        
        const product = inventoryResult.rows[0];
        const availableStock = product.stock_quantity - product.reserved_quantity;
        
        console.log(`[Order] Product: ${product.product_name}, Available: ${availableStock}, Requested: ${quantity}`);
        
        if (availableStock < quantity) {
            throw new Error(`Insufficient stock. Available: ${availableStock}, Requested: ${quantity}`);
        }
        
        // 2. Calculate total amount
        const total_amount = (parseFloat(product.price) * quantity).toFixed(2);
        
        // 3. Create order record
        const orderResult = await client.query(
            `INSERT INTO orders (user_id, product_id, quantity, total_amount, status)
             VALUES ($1, $2, $3, $4, 'pending') 
             RETURNING order_id, created_at`,
            [user_id, product_id, quantity, total_amount]
        );
        
        const order = orderResult.rows[0];
        console.log(`[Order] Created order_id: ${order.order_id}`);
        
        // 4. Reserve inventory
        await client.query(
            `UPDATE inventory 
             SET reserved_quantity = reserved_quantity + $1,
                 updated_at = NOW()
             WHERE product_id = $2`,
            [quantity, product_id]
        );
        
        console.log(`[Order] Reserved ${quantity} units of product ${product_id}`);
        
        // 5. Log event to audit trail
        await client.query(
            `INSERT INTO order_events (order_id, event_type, event_data)
             VALUES ($1, $2, $3)`,
            [
                order.order_id,
                'ORDER_CREATED',
                JSON.stringify({ 
                    user_id, 
                    product_id, 
                    product_name: product.product_name,
                    quantity, 
                    total_amount,
                    timestamp: new Date().toISOString()
                })
            ]
        );
        
        // Commit transaction
        await client.query('COMMIT');
        console.log(`[Order] Transaction committed for order ${order.order_id}`);
        
        // 6. Send message to queue for async processing
        const channel = getChannel();
        const message = {
            order_id: order.order_id,
            user_id,
            product_id,
            product_name: product.product_name,
            quantity,
            total_amount,
            timestamp: new Date().toISOString()
        };
        
        channel.sendToQueue(
            'order_processing',
            Buffer.from(JSON.stringify(message)),
            { 
                persistent: true, // Message survives broker restart
                contentType: 'application/json'
            }
        );
        
        const processingTime = Date.now() - startTime;
        console.log(`[Order] Order ${order.order_id} queued for processing (${processingTime}ms)`);
        
        res.status(201).json({
            success: true,
            data: {
                order_id: order.order_id,
                status: 'pending',
                user_id,
                product_name: product.product_name,
                quantity,
                total_amount: parseFloat(total_amount),
                created_at: order.created_at,
                processing_time_ms: processingTime
            },
            message: 'Order created successfully and queued for processing'
        });
        
    } catch (error) {
        // Rollback transaction on error
        await client.query('ROLLBACK');
        console.error(`[Order] Failed:`, error.message);
        
        res.status(400).json({ 
            success: false,
            error: error.message 
        });
    } finally {
        // Always release the client back to pool
        client.release();
    }
});

// Get order by ID
app.get('/api/orders/:order_id', async (req, res) => {
    try {
        const result = await pool.query(
            `SELECT 
                o.order_id,
                o.user_id,
                o.product_id,
                i.product_name,
                o.quantity,
                o.total_amount,
                o.status,
                o.created_at,
                o.updated_at
             FROM orders o
             JOIN inventory i ON o.product_id = i.product_id
             WHERE o.order_id = $1`,
            [req.params.order_id]
        );
        
        if (result.rows.length === 0) {
            return res.status(404).json({ 
                success: false,
                error: 'Order not found' 
            });
        }
        
        res.json({
            success: true,
            data: result.rows[0]
        });
    } catch (error) {
        console.error('Error fetching order:', error);
        res.status(500).json({ 
            success: false,
            error: 'Failed to fetch order' 
        });
    }
});

// Get user's orders
app.get('/api/users/:user_id/orders', async (req, res) => {
    try {
        const { limit = 100, offset = 0 } = req.query;
        
        const result = await pool.query(
            `SELECT 
                o.order_id,
                o.product_id,
                i.product_name,
                o.quantity,
                o.total_amount,
                o.status,
                o.created_at
             FROM orders o
             JOIN inventory i ON o.product_id = i.product_id
             WHERE o.user_id = $1
             ORDER BY o.created_at DESC
             LIMIT $2 OFFSET $3`,
            [req.params.user_id, limit, offset]
        );
        
        res.json({
            success: true,
            count: result.rows.length,
            data: result.rows
        });
    } catch (error) {
        console.error('Error fetching user orders:', error);
        res.status(500).json({ 
            success: false,
            error: 'Failed to fetch orders' 
        });
    }
});

// Get order events (audit trail)
app.get('/api/orders/:order_id/events', async (req, res) => {
    try {
        const result = await pool.query(
            `SELECT 
                event_id,
                event_type,
                event_data,
                created_at
             FROM order_events
             WHERE order_id = $1
             ORDER BY created_at ASC`,
            [req.params.order_id]
        );
        
        res.json({
            success: true,
            count: result.rows.length,
            data: result.rows
        });
    } catch (error) {
        console.error('Error fetching order events:', error);
        res.status(500).json({ 
            success: false,
            error: 'Failed to fetch order events' 
        });
    }
});

// ==================== STATISTICS ENDPOINTS ====================

app.get('/api/stats', async (req, res) => {
    try {
        const result = await pool.query(`
            SELECT 
                COUNT(*) as total_orders,
                COUNT(CASE WHEN status = 'pending' THEN 1 END) as pending_orders,
                COUNT(CASE WHEN status = 'confirmed' THEN 1 END) as confirmed_orders,
                COUNT(CASE WHEN status = 'failed' THEN 1 END) as failed_orders,
                COALESCE(SUM(total_amount), 0) as total_revenue,
                COALESCE(AVG(total_amount), 0) as avg_order_value,
                MAX(created_at) as last_order_time
            FROM orders
        `);
        
        res.json({
            success: true,
            data: result.rows[0]
        });
    } catch (error) {
        console.error('Error fetching stats:', error);
        res.status(500).json({ 
            success: false,
            error: 'Failed to fetch statistics' 
        });
    }
});

// ==================== ERROR HANDLING ====================

// 404 handler
app.use((req, res) => {
    res.status(404).json({ 
        success: false,
        error: 'Endpoint not found' 
    });
});

// Global error handler
app.use((err, req, res, next) => {
    console.error('Unhandled error:', err);
    res.status(500).json({ 
        success: false,
        error: 'Internal server error' 
    });
});

// ==================== SERVER STARTUP ====================

const PORT = process.env.PORT || 3000;

async function startServer() {
    try {
        // Connect to RabbitMQ first
        await connectRabbitMQ();
        
        // Start Express server
        app.listen(PORT, () => {
            console.log('');
            console.log('═══════════════════════════════════════════');
            console.log('🚀 Order Processing API Server Started');
            console.log('═══════════════════════════════════════════');
            console.log(`📍 URL: http://localhost:${PORT}`);
            console.log(`🏥 Health: http://localhost:${PORT}/health`);
            console.log(`📦 Inventory: http://localhost:${PORT}/api/inventory`);
            console.log(`📊 Stats: http://localhost:${PORT}/api/stats`);
            console.log('═══════════════════════════════════════════');
            console.log('');
        });
        
        // Graceful shutdown
        process.on('SIGINT', async () => {
            console.log('\n🛑 Shutting down gracefully...');
            await closeRabbitMQ();
            await pool.end();
            process.exit(0);
        });
        
    } catch (error) {
        console.error('❌ Failed to start server:', error);
        process.exit(1);
    }
}

startServer();