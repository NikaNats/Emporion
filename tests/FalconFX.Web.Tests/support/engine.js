import { connect } from "node:net";

// Publishes order books the way the engine does (OrderBookDepth in trading.proto), without packages.

function varint(value) {
    const bytes = [];
    let rest = BigInt.asUintN(64, BigInt(value));
    do {
        bytes.push(Number(rest & 127n) | (rest > 127n ? 128 : 0));
        rest >>= 7n;
    } while (rest);
    return Buffer.from(bytes);
}

const number = (field, value) => value ? Buffer.concat([varint(field << 3), varint(value)]) : Buffer.alloc(0);
const bytes = (field, value) => Buffer.concat([varint(field << 3 | 2), varint(value.length), value]);
const level = ({ price, quantity }) => Buffer.concat([number(1, price), number(2, quantity)]);

const encode = book => Buffer.concat([
    bytes(1, Buffer.from(book.symbol)), number(2, book.lastPrice),
    ...book.bids.map(l => bytes(3, level(l))), ...book.asks.map(l => bytes(4, level(l))),
    number(5, book.epoch), number(6, book.sequence), number(7, book.timestamp),
    bytes(8, Buffer.concat([number(1, book.priceFormat.offset), number(2, book.priceFormat.decimals),
        number(3, book.priceFormat.minPrice), number(4, book.priceFormat.maxPrice)]))
]);

export function openEngine(redis) {
    const [host, port] = redis.split(":");
    const socket = connect(Number(port), host);
    socket.resume();
    return {
        publish(book) {
            const message = encode({ timestamp: Date.now(), ...book });
            socket.write(Buffer.concat([
                Buffer.from(`*3\r\n$7\r\nPUBLISH\r\n$12\r\nbook_updates\r\n$${message.length}\r\n`), message, Buffer.from("\r\n")
            ]));
        },
        close: () => socket.end()
    };
}
