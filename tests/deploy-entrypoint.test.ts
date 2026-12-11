import { describe, expect, it } from 'vitest';

import { mapExitCode, signalExitCode } from '../deploy/entrypoint.ts';

describe('container entrypoint', () => {
  it('maps worker-busy to 0 so Docker does not restart it', () => {
    expect(mapExitCode(78)).toBe(0);
  });

  it('passes ordinary exit codes through', () => {
    expect(mapExitCode(1)).toBe(1);
    expect(mapExitCode(null)).toBe(1);
  });

  it('reports a signal-killed child with the shell convention', () => {
    expect(signalExitCode('SIGINT')).toBe(130);
    expect(signalExitCode('SIGTERM')).toBe(143);
  });
});
