import { Webhook } from '../dist/alerts/delivery.js';
import { ManualClock } from '../dist/core/time.js';
import { Beacon } from '../dist/runtime/beacon.js';
import { epoch, makeExclusion, makeIncident, minute, objective, request, service, source } from '../scripts/scenario.mjs';

const [journal, point, url] = process.argv.slice(2);
const clock = new ManualClock(epoch + 3 * minute);
const transport = url ? new Webhook(url, 2_000) : undefined;
const beacon = await Beacon.open({
  journal, clock, transport,
  boundary(current) {
    if (current === point) {
      process.kill(process.pid, 'SIGKILL');
    }
  },
});

try {
  switch (point) {
    case 'budget.beforePublish':
      await beacon.refresh(service);
      break;
    case 'gate.beforeIssue':
      await beacon.issue(request('interrupted'));
      break;
    case 'alert.afterSend':
      await beacon.dispatch(1);
      break;
    case 'exclusion.beforeCommit':
      await beacon.publishObjective(objective({ service: 'other' }));
      await beacon.routeSource(source('foreign', { service: 'other' }));
      await beacon.confirmIncident(makeIncident());
      await beacon.confirmIncident({ service: 'other', id: 'partner-incident', confirmedBy: 'operator', fromAlert: null, note: 'Partner outage' });
      await beacon.reviseExclusionBatch([
        makeExclusion(),
        makeExclusion({ service: 'other', incidentId: 'partner-incident', sources: ['foreign'] }),
      ]);
      break;
  }
  throw new Error('controlled crash boundary was not reached');
} finally {
  await beacon.close();
}
