import { createServer } from 'node:http';

export async function receiver(rejections = 0) {
  const accepted = new Map();
  const calls = [];
  let remainingRejections = rejections;
  const server = createServer(async (request, response) => {
    try {
      if (request.method !== 'POST' || request.url !== '/alerts') {
        response.writeHead(404).end();
        return;
      }
      const chunks = [];
      for await (const chunk of request) {
        chunks.push(chunk);
      }
      const notice = JSON.parse(Buffer.concat(chunks).toString('utf8'));
      const key = request.headers['idempotency-key'];
      if (typeof key !== 'string' || key !== notice.id) {
        response.writeHead(400).end();
        return;
      }
      calls.push(notice);
      if (remainingRejections > 0) {
        remainingRejections -= 1;
        response.writeHead(503).end();
        return;
      }
      if (accepted.has(key) && JSON.stringify(accepted.get(key)) !== JSON.stringify(notice)) {
        response.writeHead(409).end();
        return;
      }
      accepted.set(key, notice);
      response.writeHead(202).end();
    } catch {
      response.writeHead(400).end();
    }
  });
  await new Promise((resolve, reject) => {
    server.once('error', reject);
    server.listen(0, '127.0.0.1', resolve);
  });
  return {
    url: 'http://127.0.0.1:' + server.address().port + '/alerts',
    accepted,
    calls,
    close: () => new Promise((resolve, reject) => server.close(error => error ? reject(error) : resolve())),
  };
}
