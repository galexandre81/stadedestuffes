// Copie React et ReactDOM (versions de production) dans vendor/ : le site les
// sert lui-même, sans dépendre d'un serveur tiers ni d'une connexion de plus.
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');
const out = path.join(root, 'vendor');
fs.mkdirSync(out, { recursive: true });

for (const [pkg, file] of [['react', 'react.production.min.js'], ['react-dom', 'react-dom.production.min.js']]) {
  const from = path.join(root, 'node_modules', pkg, 'umd', file);
  fs.copyFileSync(from, path.join(out, file));
  console.log(`vendor/${file}`, `${Math.round(fs.statSync(from).size / 1024)} Ko`);
}
