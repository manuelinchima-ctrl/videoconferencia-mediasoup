import { defineConfig } from 'vite';
import fs from 'node:fs';

export default defineConfig({
  server: {
    host: '0.0.0.0',
    port: 5173,
    https: {
      key: fs.readFileSync('./dev-key.pem'),
      cert: fs.readFileSync('./dev-cert.pem')
    }
  }
});
