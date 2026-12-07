import java.util.*;
import java.util.concurrent.*;

/**
 * LAB 1 — Exercise 1 — Tâche 3 : v1
 * synchronized sur deposit() et withdraw() (comme indiqué dans les commentaires de BankLab.java).
 * Le main appelle toujours from.withdraw() puis to.deposit() : deux verrous séparés,
 * le transfert n'est donc PAS atomique.
 */
public class BankLabV1 {

    static class Account {
        long balance;
        Account(long b) { balance = b; }

        // v1 : synchronized void deposit(long n) { balance += n; }
        synchronized void deposit(long n) { balance += n; }

        // v1 : synchronized boolean withdraw(long n) { ... }
        synchronized boolean withdraw(long n) {
            if (balance >= n) { balance -= n; return true; }
            return false;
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
                if (from != to && from.withdraw(10)) to.deposit(10);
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
