// pm2 start ecosystem.config.cjs
// One process only: the scheduler lives in it. Imports run as processes of their own.
module.exports = {
  apps: [{
    name: 'correl8',
    script: 'packages/server/server.js',
    cwd: __dirname,
    env: { NODE_ENV: 'production', TZ: 'Europe/Helsinki' },
    kill_timeout: 40_000, // running imports get time to stop
    max_memory_restart: '500M',
  }],
}
