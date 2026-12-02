import { Observable, Subject } from 'rxjs';
/**
 * The generic action: anything with a `type`. Every action of every store
 * is one (ts-action's `action()` makes them). A store's own union extends it.
 */
export interface AnyAction {
    type: string;
}
/**
 * An action creator: has a `type` and makes actions (ts-action's
 * `action('[x] y', payload<T>())` is one). `never[]` parameters accept a
 * creator of any payload without `any`.
 */
export interface ActionCreator<A extends AnyAction = AnyAction> {
    type: string;
    (...args: never[]): A;
}
/** The actions a creator (or a union of creators) makes. */
export type ActionOf<C extends ActionCreator> = ReturnType<C>;
/**
 * Options for createEffect
 */
export interface EffectOptions {
    dispatch?: boolean;
}
/**
 * ofType - only the actions of these creators, typed as EXACTLY those:
 * after `ofType(add)` the payload is `add`'s; after `ofType(add, remove)` a
 * union, narrowed by `type`.
 * Usage: action$.pipe(ofType(actionCreator1, actionCreator2))
 */
export declare function ofType<C extends ActionCreator[]>(...actionCreators: C): <I extends AnyAction>(action$: Observable<I>) => Observable<ActionOf<C[number]>>;
/**
 * An effect as the store runs it: the actions and the state in, actions
 * out. `A` is the store's action type (default: any action).
 */
export type EffectFactory<A extends AnyAction = AnyAction, S = unknown> = (action$: Observable<A>, state$: Observable<S>) => Observable<A>;
/** What an effect is written as; `Out` is what it emits. */
export type EffectBody<S, Out, A extends AnyAction = AnyAction> = (action$: Observable<A>, state$: Observable<S>) => Observable<Out>;
/**
 * createEffect - factory pattern for creating effects.
 * `S` is the state `state$` carries, `A` the store's actions.
 *
 *   createEffect()(action$ => action$.pipe(ofType(load), switchMap(...)))
 *   createEffect<NotesState>()((action$, state$) =>
 *     action$.pipe(ofType(save), withLatestFrom(state$), ...))
 *   createEffect({ dispatch: false })(action$ => action$.pipe(tap(...)))
 *
 * A dispatching effect emits actions; `{ dispatch: false }` may emit
 * anything (it is dropped).
 */
export declare function createEffect<S = unknown, A extends AnyAction = AnyAction>(options?: EffectOptions & {
    dispatch?: true;
}): (effectFactory: EffectBody<S, A, A>) => EffectFactory<A, S>;
export declare function createEffect<S = unknown, A extends AnyAction = AnyAction>(options: EffectOptions & {
    dispatch: false;
}): (effectFactory: EffectBody<S, unknown, A>) => EffectFactory<A, S>;
/**
 * createSubscriptionEffect - for subscription-style effects with auto-takeUntil
 * Usage: createSubscriptionEffect(destroy$)(action$ => action$.pipe(...))
 * Usage with state: createSubscriptionEffect(destroy$)((action$, state$) => ...)
 */
export declare function createSubscriptionEffect(destroy$: Subject<void>): <A extends AnyAction = AnyAction, S = unknown>(effectFactory: EffectFactory<A, S>) => EffectFactory<A, S>;
/**
 * EpicFn type - the function signature for an epic
 * Compatible with the epic$ option in createStore
 */
export type EpicFn<State, A> = (action$: Observable<A>, state$: Observable<State>) => Observable<A>;
/**
 * createEpicRegistry - combines multiple effects into a single epic
 * Usage: epic$ = createEpicRegistry(effect1, effect2, effect3)
 * Each effect may optionally receive state$ as a second argument.
 */
export declare function createEpicRegistry<State, A extends AnyAction = AnyAction>(...effects: Array<EffectFactory<A, State>>): EpicFn<State, A>;
/**
 * createEffectRegistry - alias for createEpicRegistry for semantic clarity
 * When using epic$ with createStore, effects are automatically wired together
 */
export { createEpicRegistry as createEffectRegistry };
