import { createServer } from 'node:http';
import type { AddressInfo } from 'node:net';
import type { Beacon } from '../runtime/beacon.js';
import { address, failure, respond } from './request.js';
import { resources } from './resources.js';
import type { ApiOptions } from './resources.js';

interface ListenerOptions extends ApiOptions {
  host: string;
  port: number;
  report?: (error: unknown) => void;
}

export interface Listening {
  origin: string;
  close(): Promise<void>;
}

export async function listen(beacon: Beacon, options: ListenerOptions): Promise<Listening> {
  const dispatch = resources(beacon, options);
  const server = createServer({
    maxHeaderSize: 16_384,
  }, (request, response) => {
    void (async () => {
      try {
        const target = address(request.url ?? '');
        const result = await dispatch({ ...target, method: request.method ?? '', request });
        respond(response, result.status, result.body);
      } catch (error) {
        if (!(error instanceof Error && 'status' in error && Number(error.status) < 500)) {
          options.report?.(error);
        }
        failure(response, error);
      }
    })();
  });
  server.headersTimeout = 10_000;
  server.requestTimeout = 30_000;
  server.keepAliveTimeout = 5_000;
  await new Promise<void>((resolve, reject) => {
    const failed = (error: Error): void => reject(error);
    server.once('error', failed);
    server.listen(options.port, options.host, () => {
      server.off('error', failed);
      resolve();
    });
  });
  server.on('error', error => options.report?.(error));
  const info = server.address() as AddressInfo;
  const hostname = info.address.includes(':') ? '[' + info.address + ']' : info.address;
  return {
    origin: 'http://' + hostname + ':' + info.port,
    close: () => new Promise<void>((resolve, reject) => {
      server.close(error => error ? reject(error) : resolve());
    }),
  };
}
