export class BeaconError extends Error {
  constructor(
    readonly code: string,
    message: string,
    readonly status = 400,
  ) {
    super(message);
    this.name = 'BeaconError';
  }
}

export function invalid(message: string): never {
  throw new BeaconError('invalid_input', message);
}

export function missing(message: string): never {
  throw new BeaconError('not_found', message, 404);
}

export function conflict(message: string): never {
  throw new BeaconError('conflict', message, 409);
}

export function unavailable(message: string): never {
  throw new BeaconError('unavailable', message, 503);
}
