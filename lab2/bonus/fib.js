// fib.js — deliberately slow CPU work (naive recursion). fib(35) ≈ 100 ms of pure CPU.
export function fib(n) {
  return n < 2 ? n : fib(n - 1) + fib(n - 2);
}
