// Event generator: ~500 events/s, 80% click, 12% search, 6% add_to_cart, 2% purchase.
// One extra "bot" user sends 15 clicks/s (75 per 5 s) so the bot detector has something to find.
import { Observable } from 'rxjs';

export type EventType = 'click' | 'search' | 'add_to_cart' | 'purchase';
export interface ShopEvent {
  type: EventType;
  userId: string;
  sessionId: string;
  ts: number;
  payload: { term?: string; amount?: number; productId?: string };
}

const TERMS = ['shoes', 'jacket', 'phone', 'laptop', 'watch', 'bag', 'headphones', 'jeans', 'tv', 'camera',
  'socks', 'hat', 'tablet', 'charger', 'keyboard', 'mouse', 'monitor', 'desk', 'chair', 'lamp',
  'perfume', 'sunglasses', 'wallet', 'ring', 'dress', 'shirt', 'boots', 'backpack', 'speaker', 'console'];

const rnd = (n: number) => Math.floor(Math.random() * n);
// Zipf-like: low indexes are much more popular -> a realistic top-10
const pickTerm = () => TERMS[Math.min(TERMS.length - 1, Math.floor(TERMS.length * Math.random() ** 2.5))];

export interface GenOptions { eventsPerSecond?: number; users?: number; bot?: boolean }

export function eventStream({ eventsPerSecond = 500, users = 300, bot = true }: GenOptions = {}): Observable<ShopEvent> {
  return new Observable<ShopEvent>(sub => {
    let nextSession = 0;
    const sessions = Array.from({ length: users }, () => ({ id: `s${nextSession++}`, hasCart: false }));
    const newSession = (u: number) => { sessions[u] = { id: `s${nextSession++}`, hasCart: false }; };

    const one = (): ShopEvent => {
      const r = Math.random();
      let type: EventType = r < 0.80 ? 'click' : r < 0.92 ? 'search' : r < 0.98 ? 'add_to_cart' : 'purchase';
      let u = rnd(users);
      if (Math.random() < 0.002) newSession(u);       // user leaves, comes back later with a new session
      if (type === 'purchase' && !sessions[u].hasCart) type = 'add_to_cart';  // must have a cart to buy
      const s = sessions[u];
      const ev: ShopEvent = { type, userId: `u${u}`, sessionId: s.id, ts: Date.now(), payload: {} };
      if (type === 'search') ev.payload.term = pickTerm();
      if (type === 'click' || type === 'add_to_cart') ev.payload.productId = `p${rnd(500)}`;
      if (type === 'add_to_cart') s.hasCart = true;
      if (type === 'purchase') { ev.payload.amount = +(10 + Math.random() * 190).toFixed(2); newSession(u); }
      return ev;
    };

    const TICK = 10;                                   // every 10 ms emit eventsPerSecond/100 events
    const perTick = eventsPerSecond * TICK / 1000;
    let carry = 0, botCarry = 0;
    const id = setInterval(() => {
      carry += perTick;
      while (carry >= 1) { sub.next(one()); carry--; }
      if (bot) {
        botCarry += 15 * TICK / 1000;
        while (botCarry >= 1) {
          sub.next({ type: 'click', userId: 'u-bot', sessionId: 's-bot', ts: Date.now(), payload: { productId: `p${rnd(500)}` } });
          botCarry--;
        }
      }
    }, TICK);
    return () => clearInterval(id);                    // teardown
  });
}
