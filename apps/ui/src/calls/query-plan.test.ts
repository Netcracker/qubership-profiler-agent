import { describe, expect, it } from 'vitest';

import { groupPods } from '../discovery/group-pods';
import { capabilitiesOf } from '../filter/capabilities';
import type { Condition } from '../filter/condition';
import { MOCK_FILTER_CAPABILITIES } from '../mocks/handlers';
import { planQuery } from './query-plan';

const FULL = capabilitiesOf(MOCK_FILTER_CAPABILITIES);
const STAGE_A = capabilitiesOf({ ...MOCK_FILTER_CAPABILITIES, fields: { service: ['='] }, special_values: [], orders: ['start_desc'] });

const service: Condition = { field: 'service', op: '=', values: ['billing'] };
const notService: Condition = { field: 'service', op: '!=', values: ['billing'] };
const trace: Condition = { field: 'trace_id', op: '=', values: ['abc'] };

const NAMESPACES = groupPods([
  { namespace: 'payments', service: 'billing', pod: 'billing-1', restart_time_ms: 1, time_min_ms: 0, time_max_ms: 0 },
], 0);

describe('planQuery', () => {
  it('holds the request back while /config loads', () => {
    const plan = planQuery([service], 'start_desc', undefined, null);
    expect(plan.params).toBeNull();
    expect(plan.waitingForPods).toBe(false);
  });

  it('sends every condition as a filter with the filter model', () => {
    const plan = planQuery([service, notService, trace], 'cpu_desc', FULL, null);
    expect(plan.params).toEqual({ filters: ['service=billing', 'service!=billing', 'trace_id=abc'], order: 'cpu_desc' });
    expect(plan.skipped).toEqual([]);
    expect(plan.browser).toEqual([]);
    expect(plan.serverOrdered).toBe(true);
    expect(plan.expandsPods).toBe(false);
  });

  it('leaves out the default order and an order the build lacks', () => {
    expect(planQuery([], 'start_desc', FULL, null).params).toEqual({ filters: [] });
    const plan = planQuery([], 'cpu_desc', STAGE_A, null);
    expect(plan.params).toEqual({ filters: [] });
    expect(plan.serverOrdered).toBe(false);
  });

  it('skips a condition the build lacks, with the reason', () => {
    const plan = planQuery([service, notService], 'start_desc', STAGE_A, null);
    expect(plan.params).toEqual({ filters: ['service=billing'] });
    expect(plan.skipped).toEqual([{ condition: notService, reason: 'This backend does not support != on service.' }]);
  });

  it('skips None on a field every call has and sends the rest', () => {
    const none: Condition = { field: 'service', op: '=', values: ['None'] };
    const plan = planQuery([none, trace], 'start_desc', FULL, null);
    expect(plan.params).toEqual({ filters: ['trace_id=abc'] });
    expect(plan.skipped.map((s) => s.condition)).toEqual([none]);
  });

  it('translates to pod tuples without the filter model', () => {
    const plan = planQuery([service, trace], 'start_desc', null, NAMESPACES);
    expect(plan.params).toEqual({ pods: ['payments/billing/billing-1'] });
    expect(plan.browser).toEqual([trace]);
    expect(plan.skipped).toEqual([]);
    expect(plan.expandsPods).toBe(true);
    expect(plan.serverOrdered).toBe(true);
  });

  it('waits for /pods without the filter model', () => {
    const plan = planQuery([service], 'start_desc', null, null);
    expect(plan.params).toBeNull();
    expect(plan.waitingForPods).toBe(true);
  });

  it('does not need /pods for conditions that spell out the pod without the filter model', () => {
    const namespace: Condition = { field: 'namespace', op: '=', values: ['payments'] };
    const pod: Condition = { field: 'pod', op: '=', values: ['billing-1'] };
    const plan = planQuery([namespace, service, pod], 'start_desc', null, null);
    expect(plan.params).toEqual({ pods: ['payments/billing/billing-1'] });
    expect(plan.needsPods).toBe(false);
    expect(plan.waitingForPods).toBe(false);
  });

  it('names why no call can match without the filter model', () => {
    const other: Condition = { field: 'service', op: '=', values: ['orders'] };
    expect(planQuery([other], 'start_desc', null, NAMESPACES).noMatch).toBe(
      'No pod in this window matches the namespace, service, and pod filters.',
    );
    const apart: Condition[] = [
      { field: 'duration', op: '>', values: ['2s'] },
      { field: 'duration', op: '<', values: ['1s'] },
    ];
    const plan = planQuery(apart, 'start_desc', null, NAMESPACES);
    expect(plan.noMatch).toBe('The filters exclude each other, so no call can match.');
    expect(plan.params).toBeNull();
  });

  describe('with the selection of an old link', () => {
    const selection = { services: ['payments/billing'], pods: ['orders/checkout/checkout-1'] };

    it('sends its pod tuples alongside the filters with the filter model', () => {
      const plan = planQuery([service], 'start_desc', FULL, NAMESPACES, selection);
      expect(plan.params).toEqual({ filters: ['service=billing'], pods: ['orders/checkout/checkout-1', 'payments/billing/billing-1'] });
      expect(plan.expandsPods).toBe(true);
      expect(plan.needsPods).toBe(true);
    });

    it('waits for /pods to expand its services with the filter model', () => {
      const plan = planQuery([], 'start_desc', FULL, null, selection);
      expect(plan.params).toBeNull();
      expect(plan.waitingForPods).toBe(true);
      const podsOnly = planQuery([], 'start_desc', FULL, null, { services: [], pods: ['a/b/c'] });
      expect(podsOnly.params).toEqual({ filters: [], pods: ['a/b/c'] });
      expect(podsOnly.needsPods).toBe(false);
    });

    it('sends nothing when no pod of the window is selected, with the filter model', () => {
      const plan = planQuery([], 'start_desc', FULL, NAMESPACES, { services: ['orders/cart'], pods: [] });
      expect(plan.params).toBeNull();
      expect(plan.noMatch).toBe('No pod in this window matches the namespace, service, and pod filters.');
    });

    it('expands it and intersects it with the conditions without the filter model', () => {
      expect(planQuery([service], 'start_desc', null, NAMESPACES, selection).params).toEqual({ pods: ['payments/billing/billing-1'] });
      const plan = planQuery([], 'start_desc', null, null, selection);
      expect(plan.waitingForPods).toBe(true);
      expect(plan.needsPods).toBe(true);
    });
  });

  it('sends trace_id None and Any as filters with the filter model', () => {
    const none: Condition = { field: 'trace_id', op: '=', values: ['None'] };
    const any: Condition = { field: 'trace_id', op: '=', values: ['Any'] };
    expect(planQuery([none, any], 'start_desc', FULL, null).params).toEqual({ filters: ['trace_id=None', 'trace_id=Any'] });
  });

  it('sorts in the browser for any order but the default without the filter model', () => {
    expect(planQuery([], 'duration_desc', null, null).serverOrdered).toBe(false);
  });
});
