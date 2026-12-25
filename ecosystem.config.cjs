// pm2 start ecosystem.config.cjs
// One process only: the scheduler lives in it. Imports run as processes of their own.
module.exports = {
  apps: [{
    name: 'correl8',
    script: 'packages/server/server.js',
    cwd: __dirname,
    env: { NODE_ENV: 'production', TZ: 'Europe/Helsinki' },
    treekill: false, // pm2 would stop running imports at once; the server gives them time
    kill_timeout: 60_000, // running imports get time to stop and to save a renewed sign-in
    max_memory_restart: '500M',
  }],
}
