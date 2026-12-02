const path = require('node:path');

module.exports = {
  apps: [{
    name: 'cloudcli-autoresume',
    cwd: __dirname,
    script: path.join(__dirname, '.venv', 'bin', 'python'),
    interpreter: 'none',
    args: ['-m', 'cloudcli_autoresume', 'run', '--service-log'],
    exec_mode: 'fork',
    instances: 1,
    watch: false,
    vizion: false,
    autorestart: true,
    restart_delay: 5000,
    kill_timeout: 25000,
    out_file: '/dev/null',
    error_file: '/dev/null',
    env: { CLOUDCLI_AUTORESUME_PM2_MODE: 'observe' },
    env_observe: { CLOUDCLI_AUTORESUME_PM2_MODE: 'observe' },
    env_dry_run: { CLOUDCLI_AUTORESUME_PM2_MODE: 'dry-run' },
    env_auto: { CLOUDCLI_AUTORESUME_PM2_MODE: 'auto' },
  }],
};
