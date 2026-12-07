// Warm-up — Read the marbles. The expected marble of each item was written BEFORE running,
// then verified with TestScheduler (run mode: 1 character = 1 virtual ms).
import { test } from 'node:test';
import { deepStrictEqual } from 'node:assert';
import { TestScheduler } from 'rxjs/testing';
import { combineLatest, zip, timer } from 'rxjs';
import { map, filter, scan, mergeMap, concatMap, switchMap, take } from 'rxjs/operators';

const newTs = () => new TestScheduler((actual, expected) => deepStrictEqual(actual, expected));
const N = { 1: 1, 2: 2, 3: 3, 4: 4 } as const;

// 1) a$: --1--2--3--|   map(x => x * 2)
//    out: --2--4--6--|
test('1) map(x => x * 2)', () => newTs().run(({ cold, expectObservable }) => {
  const a$ = cold('--1--2--3--|', N);
  expectObservable(a$.pipe(map(x => x * 2))).toBe('--a--b--c--|', { a: 2, b: 4, c: 6 });
}));

// 2) a$: --1--2--3--4--|   filter(even), scan(sum)
//    out: -----2-----6--|      (2 -> 2, then 2+4 = 6)
test('2) filter(even) + scan(sum)', () => newTs().run(({ cold, expectObservable }) => {
  const a$ = cold('--1--2--3--4--|', N);
  expectObservable(a$.pipe(filter(x => x % 2 === 0), scan((s, x) => s + x, 0)))
    .toBe('-----a-----b--|', { a: 2, b: 6 });
}));

// 3) a$: --a-----b-----|
//    b$: -----x-----y--|
//    combineLatest: -----1--2--3--|   [a,x] [b,x] [b,y]   (once both emitted, every change)
//    zip:           -----1-----2--|   [a,x] [b,y]          (waits for pairs)
test('3) combineLatest vs zip', () => newTs().run(({ cold, expectObservable }) => {
  const a$ = cold('--a-----b-----|');
  const b$ = cold('-----x-----y--|');
  expectObservable(combineLatest([a$, b$])).toBe('-----1--2--3--|', { 1: ['a', 'x'], 2: ['b', 'x'], 3: ['b', 'y'] });
  expectObservable(zip(a$, b$)).toBe('-----1-----2--|', { 1: ['a', 'x'], 2: ['b', 'y'] });
}));

// 4) src: --a--b--c--|   inner = timer(0,10).pipe(take(2), map(i => v+i))  -> v0 now, v1 10 ms later
const inner = (v: string) => timer(0, 10).pipe(take(2), map(i => v + i));

// mergeMap  (interleaves):  a0@2 b0@5 c0@8 a1@12 b1@15 c1@18 then complete
test('4a) mergeMap', () => newTs().run(({ cold, expectObservable }) => {
  const src = cold('--a--b--c--|');
  expectObservable(src.pipe(mergeMap(inner)))
    .toBe('--a--b--c 3ms d--e--(f|)', { a: 'a0', b: 'b0', c: 'c0', d: 'a1', e: 'b1', f: 'c1' });
}));

// concatMap (serialises):   a0@2 (a1 b0)@12 (b1 c0)@22 c1@32 then complete
test('4b) concatMap', () => newTs().run(({ cold, expectObservable }) => {
  const src = cold('--a--b--c--|');
  expectObservable(src.pipe(concatMap(inner)))
    .toBe('--a 9ms (bc) 6ms (de) 6ms (f|)', { a: 'a0', b: 'a1', c: 'b0', d: 'b1', e: 'c0', f: 'c1' });
}));

// switchMap (cancels previous): a0@2 b0@5 c0@8 c1@18 then complete  (a1 and b1 never arrive)
test('4c) switchMap', () => newTs().run(({ cold, expectObservable }) => {
  const src = cold('--a--b--c--|');
  expectObservable(src.pipe(switchMap(inner)))
    .toBe('--a--b--c 9ms (d|)', { a: 'a0', b: 'b0', c: 'c0', d: 'c1' });
}));
