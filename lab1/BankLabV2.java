import java.util.*;
import java.util.concurrent.*;

/**
 * LAB 1 — Exercise 1 — Tâche 4 : v2
 * v1 (synchronized) + champ id + transfer(from, to, amt) avec lock ordering par id.
 * Même transfer() que dans BankLab.java, mais avec long balance (avant AtomicLong).
 */
public class BankLabV2 {

    // Compteur global d'IDs (nécessaire pour v2 — lock ordering)
    private static int NEXT_ID = 0;

    static class Account {
        // v2 : identifiant unique et stable pour lock ordering
        final int id = NEXT_ID++;
        long balance;
        Account(long b) { balance = b; }
        synchronized void deposit(long n) { balance += n; }
        synchronized boolean withdraw(long n) {
            if (balance >= n) { balance -= n; return true; }
            return false;
        }
    }

    // v2 : lock ordering par id (évite le deadlock)
    static boolean transfer(Account from, Account to, long amt) {
        Account first  = from.id < to.id ? from : to;
        Account second = from.id < to.id ? to   : from;

        synchronized (first) {
            synchronized (second) {
                if (from.withdraw(amt)) {
                    to.deposit(amt);
                    return true;
                }
                return false;
            }
        }
    }

    public static void main(String[] args) throws Exception {
        Account[] accounts = new Account[10];
        for (int i = 0; i < accounts.length; i++) accounts[i] = new Account(1_000);
        long before = Arrays.stream(accounts).mapToLong(a -> a.balance).sum();

        ExecutorService pool = Executors.newFixedThreadPool(8);
        for (int i = 0; i < 100_000; i++) {
            pool.submit(() -> {
                Account from = accounts[ThreadLocalRandom.current().nextInt(10)];
                Account to   = accounts[ThreadLocalRandom.current().nextInt(10)];
                if (from != to) transfer(from, to, 10);
            });
        }

        // TÂCHE 6 — Invariant checker (toutes les 100 ms)
        ScheduledExecutorService checker = Executors.newSingleThreadScheduledExecutor();
        checker.scheduleAtFixedRate(() -> {
            long sum = 0;
            for (Account a : accounts) sum += a.balance;
            System.out.println("[checker] sum=" + sum);
        }, 0, 100, TimeUnit.MILLISECONDS);

        pool.shutdown();
        pool.awaitTermination(1, TimeUnit.MINUTES);
        checker.shutdownNow();

        long after = Arrays.stream(accounts).mapToLong(a -> a.balance).sum();
        System.out.printf("Before=%d After=%d %s%n", before, after,
                before == after ? "OK" : "MONEY LEAKED!");
    }
}
