package io.tapstate.e2e;

import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;

/**
 * The deterministic player document workload: players and contacts in PostgreSQL, bets in MySQL.
 *
 * <p>Every mutation is one source row change that always changes the row it addresses, so each one produces
 * exactly one captured change. The generator keeps its own view of the live rows to guarantee that; the
 * benchmark's readback never uses this view and reads the source databases instead.
 */
final class Player360Workload {
    static final int ROWS_PER_PLAYER = 14;
    static final String[] GAMES = {"Blackjack", "Roulette", "Baccarat", "Slots", "Poker", "Craps"};
    static final String[] TIERS = {"Bronze", "Silver", "Gold", "Platinum"};
    static final String[] KINDS = {"email", "phone"};
    static final LocalDateTime SEED_BASE = LocalDateTime.of(2026, 6, 1, 0, 0);
    /** A late bet is placed before every seeded bet but arrives after them. */
    static final LocalDateTime LATE_BASE = LocalDateTime.of(2025, 1, 1, 0, 0);
    /** A new bet is placed after every seeded bet. */
    static final LocalDateTime NORMAL_BASE = LocalDateTime.of(2027, 1, 1, 0, 0);
    private static final DateTimeFormatter SQL_TIME = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");
    private static final int GENERATED_KEY_BASE = 10_000_000;
    /** Event kinds and weights per 100 mutations, in a fixed order so a seed always yields the same sequence. */
    static final List<Map.Entry<String, Integer>> WEIGHTS = List.of(
            Map.entry("bet_insert", 45), Map.entry("bet_insert_late", 5), Map.entry("bet_update", 8),
            Map.entry("bet_delete", 4), Map.entry("bet_move", 3), Map.entry("player_update", 15),
            Map.entry("contact_insert", 8), Map.entry("contact_soft_toggle", 8), Map.entry("contact_move", 3),
            Map.entry("contact_rekey", 1));
    private static final int TOTAL_WEIGHT = WEIGHTS.stream().mapToInt(Map.Entry::getValue).sum();

    record Mutation(String kind, String table, boolean mysql, String sql) {}
    record Contact(int id, int player, String kind, String value, boolean deleted) {}
    record Bet(int id, int player, String game, int amount, LocalDateTime placedAt) {}

    final int players;
    private final Random random;
    private final List<Integer> contactIds = new ArrayList<>();
    private final Map<Integer, int[]> contacts = new HashMap<>();
    private final List<Integer> betIds = new ArrayList<>();
    private final Map<Integer, Integer> betIndex = new HashMap<>();
    private final Map<Integer, int[]> bets = new HashMap<>();
    private int nextContact = GENERATED_KEY_BASE;
    private int nextBet = GENERATED_KEY_BASE;
    private int nextLate;
    private int nextName;
    private final List<Contact> seededContacts = new ArrayList<>();
    private final List<Bet> seededBets = new ArrayList<>();

    Player360Workload(int players, long seed) {
        if (players < 2) throw new IllegalArgumentException("The workload needs at least two players");
        this.players = players;
        this.random = new Random(seed);
        int contactId = 0;
        for (int player = 1; player <= players; player++) {
            for (int i = 0; i < 3; i++) {
                contactId++;
                boolean deleted = random.nextInt(10) == 0;
                var contact = new Contact(contactId, player, KINDS[random.nextInt(KINDS.length)],
                        "c" + contactId + "@example.com", deleted);
                seededContacts.add(contact);
                contactIds.add(contactId);
                contacts.put(contactId, new int[] {player, deleted ? 1 : 0});
            }
        }
        for (int id = 1; id <= players * 10; id++) {
            var bet = new Bet(id, 1 + random.nextInt(players), GAMES[random.nextInt(GAMES.length)],
                    1 + random.nextInt(500), SEED_BASE.plusSeconds(id));
            seededBets.add(bet);
            addBet(id, bet.player(), bet.amount());
        }
    }

    static int playersFor(int rows) {
        return Math.max(4, rows / ROWS_PER_PLAYER);
    }

    String tier(int player) {
        return TIERS[player % TIERS.length];
    }

    List<Contact> seededContacts() { return seededContacts; }

    List<Bet> seededBets() { return seededBets; }

    static String time(LocalDateTime value) {
        return value.format(SQL_TIME);
    }

    Mutation next() {
        int pick = random.nextInt(TOTAL_WEIGHT);
        for (var weight : WEIGHTS) {
            pick -= weight.getValue();
            if (pick < 0) return mutation(weight.getKey());
        }
        throw new IllegalStateException("Weights do not cover the draw");
    }

    private Mutation mutation(String kind) {
        return switch (kind) {
            case "bet_insert", "bet_insert_late" -> {
                int id = ++nextBet;
                int player = randomPlayer();
                int amount = 1 + random.nextInt(500);
                var placed = kind.equals("bet_insert") ? NORMAL_BASE.plusSeconds(id - GENERATED_KEY_BASE)
                        : LATE_BASE.plusSeconds(++nextLate);
                addBet(id, player, amount);
                yield bet(kind, "INSERT INTO bets VALUES (" + id + "," + player + ",'"
                        + GAMES[random.nextInt(GAMES.length)] + "'," + amount + ",'" + time(placed) + "')");
            }
            case "bet_update" -> {
                int id = randomBet();
                int[] row = bets.get(id);
                row[1] = row[1] % 500 + 1;
                yield bet(kind, "UPDATE bets SET amount=" + row[1] + " WHERE id=" + id);
            }
            case "bet_delete" -> {
                int id = randomBet();
                removeBet(id);
                yield bet(kind, "DELETE FROM bets WHERE id=" + id);
            }
            case "bet_move" -> {
                int id = randomBet();
                int[] row = bets.get(id);
                row[0] = otherPlayer(row[0]);
                yield bet(kind, "UPDATE bets SET player_id=" + row[0] + " WHERE id=" + id);
            }
            case "player_update" -> pg(kind, "players", "UPDATE players SET tier='" + TIERS[random.nextInt(TIERS.length)]
                    + "', name='Player u" + ++nextName + "' WHERE id=" + randomPlayer());
            case "contact_insert" -> {
                int id = ++nextContact;
                int player = randomPlayer();
                contactIds.add(id);
                contacts.put(id, new int[] {player, 0});
                yield pg(kind, "contacts", "INSERT INTO contacts VALUES (" + id + "," + player + ",'"
                        + KINDS[random.nextInt(KINDS.length)] + "','n" + id + "@example.com',NULL)");
            }
            case "contact_soft_toggle" -> {
                int id = contactIds.get(random.nextInt(contactIds.size()));
                int[] row = contacts.get(id);
                row[1] = 1 - row[1];
                yield pg(kind, "contacts", "UPDATE contacts SET deleted_at="
                        + (row[1] == 1 ? "TIMESTAMP '2026-01-01 00:00:00'" : "NULL") + " WHERE id=" + id);
            }
            case "contact_move" -> {
                int id = contactIds.get(random.nextInt(contactIds.size()));
                int[] row = contacts.get(id);
                row[0] = otherPlayer(row[0]);
                yield pg(kind, "contacts", "UPDATE contacts SET player_id=" + row[0] + " WHERE id=" + id);
            }
            case "contact_rekey" -> {
                int index = random.nextInt(contactIds.size());
                int id = contactIds.get(index);
                int next = ++nextContact;
                contactIds.set(index, next);
                contacts.put(next, contacts.remove(id));
                yield pg(kind, "contacts", "UPDATE contacts SET id=" + next + " WHERE id=" + id);
            }
            default -> throw new IllegalStateException("Unknown mutation " + kind);
        };
    }

    private int randomPlayer() {
        return 1 + random.nextInt(players);
    }

    private int otherPlayer(int current) {
        return 1 + (current + random.nextInt(players - 1)) % players;
    }

    private int randomBet() {
        if (betIds.isEmpty()) throw new IllegalStateException("No live bet remains to change");
        return betIds.get(random.nextInt(betIds.size()));
    }

    private void addBet(int id, int player, int amount) {
        betIndex.put(id, betIds.size());
        betIds.add(id);
        bets.put(id, new int[] {player, amount});
    }

    private void removeBet(int id) {
        int index = betIndex.remove(id);
        int last = betIds.removeLast();
        if (last != id) {
            betIds.set(index, last);
            betIndex.put(last, index);
        }
        bets.remove(id);
    }

    private static Mutation bet(String kind, String sql) {
        return new Mutation(kind, "bets", true, sql);
    }

    private static Mutation pg(String kind, String table, String sql) {
        return new Mutation(kind, table, false, sql);
    }

    /** Live rows the generator believes exist, for the unit check of its invariants. */
    int liveBets() { return betIds.size(); }

    int liveContacts() { return contactIds.size(); }

    int playerOfBet(int id) { return bets.get(id)[0]; }

    int playerOfContact(int id) { return contacts.get(id)[0]; }
}
