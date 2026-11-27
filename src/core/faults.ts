export const faultPoints = [
  'budget.beforePublish',
  'alert.beforeSend',
  'alert.afterSend',
  'gate.beforeIssue',
  'exclusion.beforeCommit',
] as const;

export type FaultPoint = (typeof faultPoints)[number];

export type Boundary = (point: FaultPoint, identity: string) => void | Promise<void>;

export const noFaults: Boundary = () => undefined;
