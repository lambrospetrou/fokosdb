import type { FokosCustomOperations } from "fokosdb/server";

/**
 * The custom operations of the partition class of the example. The Worker and the partition class
 * both import this type, so the client checks the name and the request of each call.
 */
export type CounterOps = {
	incrementCounter: { req: { by: number }; res: { value: number } };
	readCounter: { req: null; res: { value: number } };
};

type Counter = { value: number };

/**
 * The handlers. Each one runs on the partition that owns the route key, in one storage transaction:
 * the read and the write of `incrementCounter` are one atomic step, with no condition and no retry.
 */
export function counterOperations(): FokosCustomOperations<CounterOps> {
	return {
		incrementCounter: {
			readOnly: false,
			handle: (req, opCtx) => {
				// The counter is the item of the route key. The scope of a call always holds its route key, also
				// after a split of the partition. An item with another key can be on another partition.
				const { item } = opCtx.local.getItem<Counter>(opCtx.routeKey);
				const value = (item?.kind === "json" ? item.data.value : 0) + req.by;
				opCtx.local.putItem({ ...opCtx.routeKey, data: { value } });
				return { value };
			},
		},
		readCounter: {
			readOnly: true,
			handle: (_req, opCtx) => {
				const { item } = opCtx.local.getItem<Counter>(opCtx.routeKey);
				return { value: item?.kind === "json" ? item.data.value : 0 };
			},
		},
	};
}
