import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicLong;

/**
 * LAB 1 — Foundations of Concurrency & Threading
 * Exercise 1 — Bank Account Race
 *
 * Versions :
 *   v1 : synchronized sur deposit() et withdraw()          (Tâche 3)
 *   v2 : transfer(from, to) avec lock ordering par id       (Tâche 4)
 *   v3 : AtomicLong pour balance + CAS dans withdraw()     (Tâche 5)
 *   +  : Invariant checker (somme toutes les 100 ms)        (Tâche 6)
 *
 * Pour revenir à la version NON-SAFE (Tâche 1) :
 *   - remplacer AtomicLong balance par long balance
 *   - retirer "synchronized" sur deposit / withdraw
 *   - retirer le lock ordering dans transfer
 *   - appeler directement from.withdraw() + to.deposit() dans le main
 */
public class BankLab {

    // Compteur global d'IDs (nécessaire pour v2 — lock ordering)
    private static int NEXT_ID = 0;

    // ============================================================
    // CLASSE ACCOUNT — v3 (AtomicLong)
    // ============================================================
    static class Account {

        // v2 : identifiant unique et stable pour lock ordering
        final int id = NEXT_ID++;

        // v3 : AtomicLong au lieu de long → chaque opération est atomique
        AtomicLong balance = new AtomicLong();

        Account(long b) { balance.set(b); }

        // v1 + v3 : deposit atomique
        // (v1 = synchronized void deposit(long n) { balance += n; })
        void deposit(long n) {
            balance.addAndGet(n);
        }

        // v1 + v3 : withdraw atomique avec CAS (Compare-And-Set)
        // (v1 = synchronized boolean withdraw(long n) { ... })
        boolean withdraw(long n) {
            long cur;
            do {
                cur = balance.get();
                if (cur < n) return false;
            } while (!balance.compareAndSet(cur, cur - n));
            return true;
        }
    }

    // ============================================================
    // TRANSFERT — v2 : lock ordering par id (évite le deadlock)
    // ============================================================
    // Pourquoi le lock ordering ?
    //   Si T1 veut A→B (lock A puis B) et T2 veut B→A (lock B puis A)
    //   → deadlock possible.
    //   En verrouillant TOUJOURS dans l'ordre des ids, pas de cycle → pas de deadlock.
    //
    // Pourquoi verrouiller les 2 comptes même avec AtomicLong ?
    //   AtomicLong rend chaque opération atomique, mais pas la PAIRE
    //   withdraw+deposit. Entre les deux, l'argent disparaît temporairement.
    //   Il faut verrouiller les 2 comptes pour un transfert atomique.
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

    // ============================================================
    // MAIN
    // ============================================================
    public static void main(String[] args) throws Exception {

        // --- Initialisation des 10 comptes (1000 chacun) ---
        Account[] accounts = new Account[10];
        for (int i = 0; i < accounts.length; i++) accounts[i] = new Account(1_000);

        // --- Somme avant les transferts ---
        long before = Arrays.stream(accounts).mapToLong(a -> a.balance.get()).sum();

        // --- Pool de 8 threads ---
        ExecutorService pool = Executors.newFixedThreadPool(8);

        // --- 100 000 transferts aléatoires ---
        for (int i = 0; i < 100_000; i++) {
            pool.submit(() -> {
                Account from = accounts[ThreadLocalRandom.current().nextInt(10)];
                Account to   = accounts[ThreadLocalRandom.current().nextInt(10)];
                if (from != to) transfer(from, to, 10);
            });
        }

        // ============================================================
        // TÂCHE 6 — Invariant checker (toutes les 100 ms)
        // ============================================================
        // Thread séparé qui somme tous les soldes pendant que les
        // transferts tournent. Lecture NON verrouillée → peut observer
        // une somme temporairement fausse (transfert en cours).
        ScheduledExecutorService checker = Executors.newSingleThreadScheduledExecutor();
        checker.scheduleAtFixedRate(() -> {
            long sum = 0;
            for (Account a : accounts) sum += a.balance.get();
            System.out.println("[checker] sum=" + sum);
        }, 0, 100, TimeUnit.MILLISECONDS);

        // --- Arrêt ---
        pool.shutdown();
        pool.awaitTermination(1, TimeUnit.MINUTES);
        checker.shutdownNow();

        // --- Somme après les transferts ---
        long after = Arrays.stream(accounts).mapToLong(a -> a.balance.get()).sum();

        // --- Résultat ---
        System.out.printf("Before=%d After=%d %s%n", before, after,
                before == after ? "OK" : "MONEY LEAKED!");
    }
}
