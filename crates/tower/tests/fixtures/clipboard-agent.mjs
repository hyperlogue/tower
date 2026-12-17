#!/usr/bin/env node
import fs from 'node:fs';
import {createHash} from 'node:crypto';
import {spawnSync} from 'node:child_process';
import {fileURLToPath} from 'node:url';
if (process.argv[2] === 'queue') process.exit(1);
process.stdin.setRawMode(true);
const agy = process.argv[1].endsWith('/agy');
const harness = agy ? 'antigravity' : 'claude-code';
const start = agy ? {conversationId:'fixture-native'} : {session_id:'fixture-native', cwd:process.cwd()};
spawnSync(process.env.TOWER_TEST_BIN, ['hook', harness, 'SessionStart'], {input: JSON.stringify(start)});
process.stdout.write('READY\r\n\x1b[?2004h');
let pending = '';
process.stdin.on('data', bytes => {
  for (const byte of bytes) {
    pending += String.fromCharCode(byte);
    let image;
    if (pending === '\x16') {
      const xclip = type => spawnSync('xclip', ['-selection','clipboard','-t',type,'-o']);
      if (agy && !xclip('TARGETS').stdout.toString().split('\n').includes('image/png')) {
        throw new Error('Missing PNG clipboard target');
      }
      const read = xclip('image/png');
      image = read.status === 0 ? read.stdout : Buffer.alloc(0);
      pending = '';
    } else if (pending.startsWith('\x1b[200~') && pending.endsWith('\x1b[201~')) {
      const text = pending.slice(6, -6);
      if (text.startsWith('file://')) image = fs.readFileSync(fileURLToPath(text));
      else process.stdout.write(`TEXT:${pending}`);
      pending = '';
    } else if (!pending.startsWith('\x1b')) {
      process.stdout.write(`KEY:${String.fromCharCode(byte)}\r\n`);
      pending = '';
    }
    if (image !== undefined) process.stdout.write(`IMAGE:${createHash('sha256').update(image).digest('hex')}\r\n`);
  }
});
