// index.js - Complete Attendance Sync Agent with PostgreSQL Support
const express = require('express');
const cron = require('node-cron');
const path = require('path');
const fs = require('fs');
const Database = require('better-sqlite3');
const axios = require('axios');
const winston = require('winston');
const { Pool } = require('pg');
const mysql = require('mysql2/promise');
require('dotenv').config();

// ==========================================
// Configuration - Load from .env or defaults
// ==========================================
let config = {
    device_ip: process.env.DEVICE_IP || '',
    device_port: parseInt(process.env.DEVICE_PORT) || 4370,
    device_name: process.env.DEVICE_NAME || 'Main Office',
    db_type: process.env.DB_TYPE || 'postgresql',
    db_host: process.env.DB_HOST || 'localhost',
    db_port: parseInt(process.env.DB_PORT) || 5432,
    db_name: process.env.DB_NAME || 'zkteco_db',
    db_user: process.env.DB_USER || 'postgres',
    db_password: process.env.DB_PASSWORD || '',
    db_table_prefix: process.env.DB_TABLE_PREFIX || '',
    api_url: process.env.API_URL || '',
    api_key: process.env.API_KEY || '',
    sync_interval: parseInt(process.env.SYNC_INTERVAL) || 5,
    sync_last_days: parseInt(process.env.SYNC_LAST_DAYS) || 1,
    db_path: process.env.DB_PATH || path.join(__dirname, 'attendance.db'),
    log_level: process.env.LOG_LEVEL || 'info'
};

// ==========================================
// Logger Setup
// ==========================================
const logger = winston.createLogger({
    level: config.log_level,
    format: winston.format.combine(
        winston.format.timestamp(),
        winston.format.printf(({ timestamp, level, message }) => {
            return `${timestamp} [${level.toUpperCase()}]: ${message}`;
        })
    ),
    transports: [
        new winston.transports.File({ filename: path.join(__dirname, 'logs', 'error.log'), level: 'error' }),
        new winston.transports.File({ filename: path.join(__dirname, 'logs', 'combined.log') }),
        new winston.transports.Console()
    ]
});

if (!fs.existsSync(path.join(__dirname, 'logs'))) {
    fs.mkdirSync(path.join(__dirname, 'logs'));
}

// ==========================================
// Database Connection Pool (ZKTeco DB)
// ==========================================
let dbPool = null;

async function createDbConnection() {
    if (!config.db_host || !config.db_name) {
        logger.warn('Database configuration incomplete. Please configure database settings.');
        return false;
    }
    
    try {
        if (config.db_type === 'postgresql') {
            dbPool = new Pool({
                host: config.db_host,
                port: config.db_port,
                database: config.db_name,
                user: config.db_user,
                password: config.db_password,
                max: 10,
                idleTimeoutMillis: 30000,
            });
            logger.info('PostgreSQL connection pool created');
            return true;
        } else if (config.db_type === 'mysql') {
            dbPool = mysql.createPool({
                host: config.db_host,
                port: config.db_port,
                database: config.db_name,
                user: config.db_user,
                password: config.db_password,
                waitForConnections: true,
                connectionLimit: 10,
                queueLimit: 0
            });
            logger.info('MySQL connection pool created');
            return true;
        }
        return false;
    } catch (error) {
        logger.error(`Failed to create database connection: ${error.message}`);
        return false;
    }
}

async function testDbConnection() {
    if (!dbPool) return false;
    try {
        if (config.db_type === 'postgresql') {
            const client = await dbPool.connect();
            const result = await client.query('SELECT 1 as test');
            client.release();
            return result.rows[0].test === 1;
        } else if (config.db_type === 'mysql') {
            const connection = await dbPool.getConnection();
            const [rows] = await connection.query('SELECT 1 as test');
            connection.release();
            return rows[0].test === 1;
        }
        return false;
    } catch (error) {
        logger.error(`Database connection test failed: ${error.message}`);
        return false;
    }
}

// ==========================================
// Local SQLite Database
// ==========================================
const localDb = new Database(config.db_path);

localDb.exec(`
    CREATE TABLE IF NOT EXISTS sync_queue (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        employee_id INTEGER,
        employee_code TEXT,
        first_name TEXT,
        last_name TEXT,
        biometric_id TEXT,
        check_in_time DATETIME,
        check_out_time DATETIME,
        synced INTEGER DEFAULT 0,
        retry_count INTEGER DEFAULT 0,
        created_at DATETIME DEFAULT CURRENT_TIMESTAMP
    );
    
    CREATE TABLE IF NOT EXISTS sync_logs (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        sync_id TEXT NOT NULL,
        total_records INTEGER,
        new_records INTEGER,
        duplicate_records INTEGER,
        failed_records INTEGER,
        status TEXT,
        error_message TEXT,
        created_at DATETIME DEFAULT CURRENT_TIMESTAMP
    );
    
    CREATE TABLE IF NOT EXISTS sync_state (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        last_sync_time DATETIME,
        last_sync_id TEXT,
        updated_at DATETIME DEFAULT CURRENT_TIMESTAMP
    );
    
    CREATE TABLE IF NOT EXISTS biometric_mapping (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        employee_id INTEGER NOT NULL,
        employee_code TEXT NOT NULL,
        biometric_id TEXT NOT NULL,
        created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
        updated_at DATETIME DEFAULT CURRENT_TIMESTAMP,
        UNIQUE(employee_id),
        UNIQUE(biometric_id)
    );
`);

const stateCount = localDb.prepare('SELECT COUNT(*) as count FROM sync_state').get();
if (stateCount.count === 0) {
    const defaultTime = new Date();
    defaultTime.setDate(defaultTime.getDate() - config.sync_last_days);
    localDb.prepare('INSERT INTO sync_state (last_sync_time) VALUES (?)').run(defaultTime.toISOString());
}

function getLastSyncTime() {
    const row = localDb.prepare('SELECT last_sync_time FROM sync_state ORDER BY id DESC LIMIT 1').get();
    if (row && row.last_sync_time) {
        return new Date(row.last_sync_time);
    }
    const defaultTime = new Date();
    defaultTime.setDate(defaultTime.getDate() - config.sync_last_days);
    return defaultTime;
}

function saveLastSyncTime(date, syncId) {
    localDb.prepare(`INSERT INTO sync_state (last_sync_time, last_sync_id) VALUES (?, ?)`).run(date.toISOString(), syncId);
}

// ==========================================
// Fetch Attendance from ZKTeco Database
// ==========================================
async function fetchAttendance(startDate, endDate) {
    if (!dbPool) {
        logger.error('No database connection available');
        return [];
    }
    
    const start = startDate.toISOString().split('T')[0];
    const end = endDate.toISOString().split('T')[0];
    const prefix = config.db_table_prefix ? `${config.db_table_prefix}_` : '';
    
    try {
        if (config.db_type === 'postgresql') {
            const query = `
                WITH ordered_punches AS (
                    SELECT
                        t.id AS transaction_id,
                        t.emp_id,
                        t.punch_time,
                        t.punch_state,
                        e.first_name,
                        e.last_name,
                        e.emp_code,
                        LAG(t.punch_time) OVER (PARTITION BY t.emp_id ORDER BY t.punch_time) as previous_punch_time,
                        LAG(t.punch_state) OVER (PARTITION BY t.emp_id ORDER BY t.punch_time) as previous_punch_state
                    FROM
                        ${prefix}iclock_transaction t
                    INNER JOIN
                        ${prefix}personnel_employee e ON t.emp_id = e.id
                    WHERE
                        t.punch_time IS NOT NULL
                        AND t.punch_time::date BETWEEN $1 AND $2
                )
                SELECT
                    op.emp_id AS employee_id,
                    op.emp_code,
                    op.first_name,
                    op.last_name,
                    CASE
                        WHEN op.punch_state = '1' AND op.previous_punch_state = '0'
                            AND op.punch_time::date = op.previous_punch_time::date
                        THEN op.previous_punch_time
                        ELSE NULL
                    END AS check_in_time,
                    CASE
                        WHEN op.punch_state = '1' THEN op.punch_time
                        ELSE NULL
                    END AS check_out_time
                FROM
                    ordered_punches op
                WHERE
                    op.punch_state = '1'
                    AND op.previous_punch_state = '0'
                    AND op.punch_time::date = op.previous_punch_time::date
                ORDER BY
                    op.punch_time DESC;
            `;
            
            const result = await dbPool.query(query, [start, end]);
            const mappings = localDb.prepare('SELECT employee_id, biometric_id FROM biometric_mapping').all();
            const mappingMap = new Map();
            mappings.forEach(m => mappingMap.set(m.employee_id, m.biometric_id));
            
            return result.rows.map(record => ({
                ...record,
                biometric_id: mappingMap.get(record.employee_id) || ''
            }));
            
        } else if (config.db_type === 'mysql') {
            const query = `
                SELECT 
                    t.emp_id AS employee_id,
                    e.emp_code,
                    e.first_name,
                    e.last_name,
                    MIN(CASE WHEN t.punch_state = 0 THEN t.punch_time END) AS check_in_time,
                    MAX(CASE WHEN t.punch_state = 1 THEN t.punch_time END) AS check_out_time
                FROM ${prefix}iclock_transaction t
                INNER JOIN ${prefix}personnel_employee e ON t.emp_id = e.id
                WHERE DATE(t.punch_time) BETWEEN ? AND ?
                GROUP BY t.emp_id, e.emp_code, e.first_name, e.last_name, DATE(t.punch_time)
                HAVING check_in_time IS NOT NULL AND check_out_time IS NOT NULL
                ORDER BY t.punch_time DESC;
            `;
            
            const [rows] = await dbPool.query(query, [start, end]);
            const mappings = localDb.prepare('SELECT employee_id, biometric_id FROM biometric_mapping').all();
            const mappingMap = new Map();
            mappings.forEach(m => mappingMap.set(m.employee_id, m.biometric_id));
            
            return rows.map(record => ({
                ...record,
                biometric_id: mappingMap.get(record.employee_id) || ''
            }));
        }
        return [];
    } catch (error) {
        logger.error(`Error fetching attendance: ${error.message}`);
        return [];
    }
}

// ==========================================
// Queue Management
// ==========================================
function queueRecords(records) {
    const insert = localDb.prepare(`
        INSERT INTO sync_queue (employee_id, employee_code, first_name, last_name, biometric_id, check_in_time, check_out_time, synced)
        VALUES (?, ?, ?, ?, ?, ?, ?, 0)
    `);
    
    const insertMany = localDb.transaction((records) => {
        for (const record of records) {
            insert.run(
                record.employee_id || null,
                record.emp_code || '',
                record.first_name || '',
                record.last_name || '',
                record.biometric_id || '',
                record.check_in_time ? new Date(record.check_in_time).toISOString() : null,
                record.check_out_time ? new Date(record.check_out_time).toISOString() : null
            );
        }
    });
    
    insertMany(records);
    logger.info(`Queued ${records.length} attendance records`);
}

function getPendingRecords() {
    return localDb.prepare(`SELECT * FROM sync_queue WHERE synced = 0 AND retry_count < 5 ORDER BY created_at`).all();
}

function markAsSynced(ids) {
    const update = localDb.prepare('UPDATE sync_queue SET synced = 1 WHERE id = ?');
    const updateMany = localDb.transaction((ids) => {
        for (const id of ids) update.run(id);
    });
    updateMany(ids);
}

function incrementRetry(ids) {
    const update = localDb.prepare('UPDATE sync_queue SET retry_count = retry_count + 1 WHERE id = ?');
    const updateMany = localDb.transaction((ids) => {
        for (const id of ids) update.run(id);
    });
    updateMany(ids);
}

// ==========================================
// Sync to Cloud API
// ==========================================
async function syncToCloud(records, syncId) {
    if (!config.api_url) {
        logger.info('No cloud API configured - storing records locally only');
        return { success: true, processed: records.length, duplicates: 0, failed: 0, errors: [] };
    }
    
    try {
        const formattedRecords = records.map(r => ({
            employee_id: r.employee_id,
            employee_code: r.employee_code,
            employee_name: `${r.first_name} ${r.last_name}`,
            biometric_id: r.biometric_id,
            check_in: r.check_in_time,
            check_out: r.check_out_time,
            date: r.check_in_time ? new Date(r.check_in_time).toISOString().split('T')[0] : null
        }));
        
        const response = await axios.post(`${config.api_url}/sync`, {
            sync_id: syncId,
            device_name: config.device_name,
            records: formattedRecords
        }, {
            headers: { 'X-API-Key': config.api_key, 'Content-Type': 'application/json' },
            timeout: 30000
        });
        
        if (response.data.success) {
            return {
                success: true,
                processed: response.data.processed,
                duplicates: response.data.duplicates || 0,
                failed: response.data.failed || 0,
                errors: response.data.errors || []
            };
        } else {
            throw new Error(response.data.error || 'Unknown error');
        }
    } catch (error) {
        logger.error(`Sync failed: ${error.message}`);
        return { success: false, error: error.message };
    }
}

// ==========================================
// Main Sync Process
// ==========================================
async function performSync() {
    const syncStart = new Date();
    const syncId = `${syncStart.getTime()}-${Math.random().toString(36).substr(2, 9)}`;
    logger.info(`========== Starting sync: ${syncId} ==========`);
    
    try {
        if (!config.db_host || !config.db_name) {
            logger.warn('Database not configured.');
            return;
        }
        
        const lastSyncTime = getLastSyncTime();
        const endTime = new Date();
        logger.info(`Syncing attendance from ${lastSyncTime.toISOString()} to ${endTime.toISOString()}`);
        
        const newRecords = await fetchAttendance(lastSyncTime, endTime);
        
        if (newRecords.length === 0) {
            logger.info('No new attendance records found');
            await logSyncResult(syncId, 0, 0, 0, 0, 'completed');
            saveLastSyncTime(endTime, syncId);
            return;
        }
        
        logger.info(`Found ${newRecords.length} new attendance records`);
        queueRecords(newRecords);
        
        const pendingRecords = getPendingRecords();
        if (pendingRecords.length === 0) return;
        
        const result = await syncToCloud(pendingRecords, syncId);
        
        if (result.success) {
            markAsSynced(pendingRecords.map(r => r.id));
            saveLastSyncTime(endTime, syncId);
            await logSyncResult(syncId, pendingRecords.length, result.processed, result.duplicates, result.failed, result.failed > 0 ? 'completed_with_errors' : 'completed');
            logger.info(`Sync completed: ${result.processed} processed`);
        } else {
            incrementRetry(pendingRecords.map(r => r.id));
            await logSyncResult(syncId, pendingRecords.length, 0, 0, pendingRecords.length, 'failed', result.error);
            logger.error(`Sync failed: ${result.error}`);
        }
    } catch (error) {
        logger.error(`Sync process error: ${error.message}`);
        await logSyncResult(syncId, 0, 0, 0, 0, 'failed', error.message);
    }
    logger.info(`========== Sync completed: ${syncId} ==========`);
}

async function logSyncResult(syncId, total, newRecords, duplicates, failed, status, error = null) {
    const insert = localDb.prepare(`INSERT INTO sync_logs (sync_id, total_records, new_records, duplicate_records, failed_records, status, error_message) VALUES (?, ?, ?, ?, ?, ?, ?)`);
    insert.run(syncId, total, newRecords, duplicates, failed, status, error);
}

// ==========================================
// Express Web UI
// ==========================================
const app = express();
app.use(express.json());
app.use(express.static(path.join(__dirname, 'public')));

app.get('/api/status', async (req, res) => {
    const pendingCount = localDb.prepare('SELECT COUNT(*) as count FROM sync_queue WHERE synced = 0').get();
    const state = localDb.prepare('SELECT * FROM sync_state ORDER BY id DESC LIMIT 1').get();
    const dbConnected = await testDbConnection();
    res.json({
        success: true, device_name: config.device_name, db_connected: dbConnected,
        pending_records: pendingCount.count, last_sync: state?.last_sync_time,
        config: { device_ip: config.device_ip, device_port: config.device_port, db_type: config.db_type, db_host: config.db_host, db_port: config.db_port, db_name: config.db_name, db_user: config.db_user, sync_interval: config.sync_interval, sync_last_days: config.sync_last_days, api_url: config.api_url }
    });
});

app.get('/api/logs', (req, res) => {
    const limit = parseInt(req.query.limit) || 50;
    res.json(localDb.prepare('SELECT * FROM sync_logs ORDER BY created_at DESC LIMIT ?').all(limit));
});

app.get('/api/pending', (req, res) => {
    res.json({ records: localDb.prepare(`SELECT * FROM sync_queue WHERE synced = 0 ORDER BY created_at DESC LIMIT 100`).all() });
});

app.get('/api/queue-records', (req, res) => {
    const limit = parseInt(req.query.limit) || 50;
    res.json({ records: localDb.prepare(`SELECT * FROM sync_queue ORDER BY created_at DESC LIMIT ?`).all(limit) });
});

app.post('/api/sync/manual', async (req, res) => {
    res.json({ success: true, message: 'Sync started' });
    performSync();
});

app.post('/api/db/test', async (req, res) => {
    if (!config.db_host || !config.db_name) {
        res.json({ success: false, message: 'Database not configured.' });
        return;
    }
    const connected = await testDbConnection();
    res.json({ success: connected, message: connected ? 'Database connected successfully' : 'Failed to connect to database' });
});

app.get('/api/db/test-data', async (req, res) => {
    try {
        if (!dbPool) return res.status(500).json({ success: false, error: 'Database not configured' });
        const prefix = config.db_table_prefix ? `${config.db_table_prefix}_` : '';
        const results = {};
        
        if (config.db_type === 'postgresql') {
            const tables = await dbPool.query(`SELECT table_name FROM information_schema.tables WHERE table_schema = 'public' AND table_name LIKE '%${prefix}%' ORDER BY table_name`);
            results.tables = tables.rows.map(t => t.table_name);
            const count = await dbPool.query(`SELECT COUNT(*) as count FROM ${prefix}personnel_employee`);
            results.total_employees = parseInt(count.rows[0].count);
            const employees = await dbPool.query(`SELECT id, emp_code, first_name, last_name FROM ${prefix}personnel_employee LIMIT 10`);
            results.sample_employees = employees.rows;
            const attendance = await dbPool.query(`SELECT t.emp_id, t.punch_time, t.punch_state, e.emp_code, e.first_name, e.last_name FROM ${prefix}iclock_transaction t INNER JOIN ${prefix}personnel_employee e ON t.emp_id = e.id ORDER BY t.punch_time DESC LIMIT 10`);
            results.recent_attendance = attendance.rows;
        } else if (config.db_type === 'mysql') {
            const [tables] = await dbPool.query(`SHOW TABLES LIKE '%${prefix}%'`);
            results.tables = tables.map(t => Object.values(t)[0]);
            const [count] = await dbPool.query(`SELECT COUNT(*) as count FROM ${prefix}personnel_employee`);
            results.total_employees = count[0].count;
            const [employees] = await dbPool.query(`SELECT id, emp_code, first_name, last_name FROM ${prefix}personnel_employee LIMIT 10`);
            results.sample_employees = employees;
            const [attendance] = await dbPool.query(`SELECT t.emp_id, t.punch_time, t.punch_state, e.emp_code, e.first_name, e.last_name FROM ${prefix}iclock_transaction t INNER JOIN ${prefix}personnel_employee e ON t.emp_id = e.id ORDER BY t.punch_time DESC LIMIT 10`);
            results.recent_attendance = attendance;
        }
        res.json({ success: true, database_type: config.db_type, database_name: config.db_name, results });
    } catch (error) {
        res.status(500).json({ success: false, error: error.message });
    }
});

app.get('/api/recent-attendance', async (req, res) => {
    try {
        if (!dbPool) return res.status(500).json({ success: false, error: 'Database not configured' });
        const days = parseInt(req.query.days) || 1;
        const endDate = new Date();
        const startDate = new Date();
        startDate.setDate(startDate.getDate() - days);
        const start = startDate.toISOString().split('T')[0];
        const end = endDate.toISOString().split('T')[0];
        const prefix = config.db_table_prefix ? `${config.db_table_prefix}_` : '';
        
        let attendance = [];
        if (config.db_type === 'postgresql') {
            const query = `
                WITH ordered_punches AS (
                    SELECT t.id, t.emp_id, t.punch_time, t.punch_state, e.first_name, e.last_name, e.emp_code,
                        LAG(t.punch_time) OVER (PARTITION BY t.emp_id ORDER BY t.punch_time) as previous_punch_time,
                        LAG(t.punch_state) OVER (PARTITION BY t.emp_id ORDER BY t.punch_time) as previous_punch_state
                    FROM ${prefix}iclock_transaction t INNER JOIN ${prefix}personnel_employee e ON t.emp_id = e.id
                    WHERE t.punch_time IS NOT NULL AND t.punch_time::date BETWEEN $1 AND $2
                )
                SELECT op.emp_id, op.emp_code, op.first_name, op.last_name,
                    CASE WHEN op.punch_state = '1' AND op.previous_punch_state = '0' AND op.punch_time::date = op.previous_punch_time::date THEN op.previous_punch_time ELSE NULL END AS check_in_time,
                    CASE WHEN op.punch_state = '1' THEN op.punch_time ELSE NULL END AS check_out_time
                FROM ordered_punches op
                WHERE op.punch_state = '1' AND op.previous_punch_state = '0' AND op.punch_time::date = op.previous_punch_time::date
                ORDER BY op.punch_time DESC LIMIT 100;
            `;
            const result = await dbPool.query(query, [start, end]);
            const mappings = localDb.prepare('SELECT employee_id, biometric_id FROM biometric_mapping').all();
            const mappingMap = new Map(mappings.map(m => [m.employee_id, m.biometric_id]));
            attendance = result.rows.map(r => ({ ...r, biometric_id: mappingMap.get(r.emp_id) || '', name: `${r.first_name} ${r.last_name}`, date: r.check_in_time ? new Date(r.check_in_time).toISOString().split('T')[0] : null }));
        }
        res.json({ success: true, attendance, count: attendance.length, date_range: { start, end } });
    } catch (error) {
        res.status(500).json({ success: false, error: error.message });
    }
});

app.post('/api/config', (req, res) => {
    Object.assign(config, req.body);
    const envContent = `# Device Configuration\nDEVICE_NAME=${config.device_name}\nDEVICE_IP=${config.device_ip}\nDEVICE_PORT=${config.device_port}\n\n# Database Configuration\nDB_TYPE=${config.db_type}\nDB_HOST=${config.db_host}\nDB_PORT=${config.db_port}\nDB_NAME=${config.db_name}\nDB_USER=${config.db_user}\nDB_PASSWORD=${config.db_password}\nDB_TABLE_PREFIX=${config.db_table_prefix || ''}\n\n# API Configuration\nAPI_URL=${config.api_url}\nAPI_KEY=${config.api_key}\n\n# Sync Configuration\nSYNC_INTERVAL=${config.sync_interval}\nSYNC_LAST_DAYS=${config.sync_last_days}\nLOG_LEVEL=${config.log_level}`;
    fs.writeFileSync(path.join(__dirname, '.env'), envContent);
    res.json({ success: true, message: 'Configuration saved. Please restart the agent.' });
});

app.get('/api/employees', async (req, res) => {
    try {
        if (!dbPool) return res.status(500).json({ success: false, error: 'Database not configured' });
        const prefix = config.db_table_prefix ? `${config.db_table_prefix}_` : '';
        const mappings = localDb.prepare('SELECT employee_id, biometric_id FROM biometric_mapping').all();
        const mappingMap = new Map(mappings.map(m => [m.employee_id, m.biometric_id]));
        
        let employees = [];
        if (config.db_type === 'postgresql') {
            const result = await dbPool.query(`SELECT id, emp_code, first_name, last_name, CONCAT(first_name, ' ', last_name) AS name FROM ${prefix}personnel_employee ORDER BY emp_code LIMIT 1000`);
            employees = result.rows.map(e => ({ id: e.id, employee_code: e.emp_code, name: e.name, first_name: e.first_name, last_name: e.last_name, biometric_id: mappingMap.get(e.id) || '' }));
        } else if (config.db_type === 'mysql') {
            const [rows] = await dbPool.query(`SELECT id, emp_code, first_name, last_name, CONCAT(first_name, ' ', last_name) AS name FROM ${prefix}personnel_employee ORDER BY emp_code LIMIT 1000`);
            employees = rows.map(e => ({ id: e.id, employee_code: e.emp_code, name: e.name, first_name: e.first_name, last_name: e.last_name, biometric_id: mappingMap.get(e.id) || '' }));
        }
        res.json({ success: true, employees, count: employees.length });
    } catch (error) {
        res.status(500).json({ success: false, error: error.message });
    }
});

app.get('/api/employees/search', async (req, res) => {
    try {
        const { q, limit = 50 } = req.query;
        if (!q || !q.trim()) return res.json({ success: true, employees: [], count: 0 });
        if (!dbPool) return res.status(500).json({ success: false, error: 'Database not configured' });
        
        const prefix = config.db_table_prefix ? `${config.db_table_prefix}_` : '';
        const searchTerm = `%${q}%`;
        const mappings = localDb.prepare('SELECT employee_id, biometric_id FROM biometric_mapping').all();
        const mappingMap = new Map(mappings.map(m => [m.employee_id, m.biometric_id]));
        
        let employees = [];
        if (config.db_type === 'postgresql') {
            const result = await dbPool.query(`SELECT id, emp_code, first_name, last_name, CONCAT(first_name, ' ', last_name) AS name FROM ${prefix}personnel_employee WHERE emp_code ILIKE $1 OR first_name ILIKE $1 OR last_name ILIKE $1 OR CONCAT(first_name, ' ', last_name) ILIKE $1 ORDER BY emp_code LIMIT $2`, [searchTerm, parseInt(limit)]);
            employees = result.rows.map(e => ({ id: e.id, employee_code: e.emp_code, name: e.name, first_name: e.first_name, last_name: e.last_name, biometric_id: mappingMap.get(e.id) || '' }));
        } else if (config.db_type === 'mysql') {
            const [rows] = await dbPool.query(`SELECT id, emp_code, first_name, last_name, CONCAT(first_name, ' ', last_name) AS name FROM ${prefix}personnel_employee WHERE emp_code LIKE ? OR first_name LIKE ? OR last_name LIKE ? OR CONCAT(first_name, ' ', last_name) LIKE ? ORDER BY emp_code LIMIT ?`, [searchTerm, searchTerm, searchTerm, searchTerm, parseInt(limit)]);
            employees = rows.map(e => ({ id: e.id, employee_code: e.emp_code, name: e.name, first_name: e.first_name, last_name: e.last_name, biometric_id: mappingMap.get(e.id) || '' }));
        }
        res.json({ success: true, employees, count: employees.length, search_term: q });
    } catch (error) {
        res.status(500).json({ success: false, error: error.message });
    }
});

app.post('/api/employees/map', async (req, res) => {
    try {
        const { employee_id, biometric_id, employee_code } = req.body;
        if (!employee_id) return res.status(400).json({ success: false, error: 'Employee ID is required' });
        
        const existing = localDb.prepare('SELECT id FROM biometric_mapping WHERE employee_id = ?').get(employee_id);
        if (existing) {
            localDb.prepare(`UPDATE biometric_mapping SET biometric_id = ?, updated_at = CURRENT_TIMESTAMP WHERE employee_id = ?`).run(biometric_id, employee_id);
        } else {
            localDb.prepare(`INSERT INTO biometric_mapping (employee_id, employee_code, biometric_id) VALUES (?, ?, ?)`).run(employee_id, employee_code || '', biometric_id);
        }
        res.json({ success: true, message: 'Employee mapping saved successfully' });
    } catch (error) {
        res.status(500).json({ success: false, error: error.message });
    }
});

// ==========================================
// Start the Agent
// ==========================================
async function start() {
    logger.info('========================================');
    logger.info('AttendSync Agent v2.0.0');
    logger.info('========================================');
    logger.info(`Device: ${config.device_name || 'Not configured'}`);
    logger.info(`Database: ${config.db_host ? `${config.db_type}://${config.db_host}:${config.db_port}/${config.db_name}` : 'Not configured'}`);
    logger.info(`Sync Interval: ${config.sync_interval} minutes`);
    
    if (config.db_host && config.db_name) {
        await createDbConnection();
        const dbConnected = await testDbConnection();
        logger.info(dbConnected ? '✅ Database connection successful' : '❌ Database connection failed');
    } else {
        logger.warn('⚠️ Database not configured. Please configure in the web interface.');
    }
    
    cron.schedule(`*/${config.sync_interval} * * * *`, () => performSync());
    logger.info(`Sync scheduled every ${config.sync_interval} minutes`);
    
    const PORT = 3000;
    app.listen(PORT, () => {
        logger.info(`========================================`);
        logger.info(`Web UI running at: http://localhost:${PORT}`);
        logger.info(`========================================`);
    });
    
    setTimeout(() => { if (config.db_host && config.db_name) performSync(); }, 10000);
}

process.on('SIGINT', async () => {
    logger.info('Shutting down...');
    if (dbPool) await dbPool.end();
    localDb.close();
    process.exit(0);
});

start();