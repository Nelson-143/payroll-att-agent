// scripts/install-service.js
const Service = require('node-windows').Service;

const svc = new Service({
    name: 'Payroll Attendance Agent',
    description: 'Syncs attendance data from biometric devices to FlashPayroll',
    script: require('path').join(__dirname, '..', 'index.js'),
    nodeOptions: ['--harmony', '--max_old_space_size=4096'],
    env: [{
        name: "NODE_ENV",
        value: "production"
    }]
});

svc.on('install', () => {
    console.log('✅Service installed successfully!');
    svc.start();
});

svc.on('alreadyinstalled', () => {
    console.log('✅Service already installed');
});

svc.install();