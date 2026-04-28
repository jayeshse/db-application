const pool = require('./database');

async function testConnection() {
    try {
        const result = await pool.query('SELECT NOW()');
        console.log('✓ Database connection successful!');
        console.log('Current time from DB:', result.rows[0].now);
        
        // Test inventory query
        const inventory = await pool.query('SELECT * FROM inventory');
        console.log(`✓ Found ${inventory.rows.length} products in inventory`);
        
        await pool.end();
        process.exit(0);
    } catch (error) {
        console.error('✗ Database connection failed:', error);
        process.exit(1);
    }
}

testConnection();