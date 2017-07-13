### Multithreading in RxJava
Imperative threading is outdated. We have already use ExecutorService as a declarative threading in Java.
RxJava goes one step further due to its laziness. Unless you subscribe, there were not any performed actions.
When you create an observable as using the `Observable.create()` method, and if you don't use any threading in there,
the onNext() callback would be called in the subscribed thread. (caller)

#### Scheduler
RxJava is concurrency-agnostic. However, some abstractions to deal with threads are exposed to end user.
All you have to know when you deal with threading is How to apply a scheduler.
It is subscribeOn() and observeOn() operators.

See below marble diagram for the sake of easy understanding.
![SubscribeOnObserveOn](http://reactivex.io/documentation/operators/images/schedulers.png)


There are some built-in scheduler in RxJava

`Schedulers.newThread()` simply starts a new thread every time it is requested.
It is hardly useful, though. Because there would be not only a latency when a new thread is created, 
but also not reusable stack spaces.

`Schedulers.io()` is similar to `Schedulers.netThread()` but it reuses finished thread in the thread pool.
It uses a kind of cached thread pool because, as you already know for the name of operator IO, it handles tasks
that can be delayed or take long time to be done. In that case, thread pool can be large because of delayed workers.
This situation must be considered and we'll take a look at best practice about this later on.

`Schedulers.computation()` is a scheduler that specializes in cpu-bound tasks. The cpu-bound tasks are not blocked by
 Disk or Network I/O, Sleeping or Waiting for lock. So, Scheduling over the number of cpu cores can just be a burden
 because of context switching between each threads. In this reason, `Schedulers.computation()` uses FixedThreadPool that
 has workers as many cpu cores as runtime has.
 
 `Schedulers.from(Executor executor)` is the most flexible version of scheduler because you can provide you own executor.
 See below for the example of custom scheduler. 
 
```java
ThreadFactory threadFactory = new ThreadFactory() {
    AtomicInteger threadSeq = new AtomicInteger(0);

    @Override
    public Thread newThread(@NonNull Runnable runnable) {
        Thread thread = new Thread(runnable);
        thread.setName("CustomThread#" + threadSeq.incrementAndGet());

        System.out.println("Thread has been created : " + thread.getName());
        return thread;
    }
};

Executor executor = new ThreadPoolExecutor(
    2,
    10,
    0L, TimeUnit.MILLISECONDS,
    new LinkedBlockingDeque<>(3),
    threadFactory
);

Scheduler customScheduler = Schedulers.from(executor);

prepareLock();

Observable.range(1, 10)
    .flatMap((value) -> Observable.create((ObservableOnSubscribe<Integer>)observer -> {
        try {
            Thread.sleep(2000);
            observer.onNext(value);
            observer.onComplete();
        } catch (Throwable throwable) {
            observer.onError(throwable);
        }

    }).subscribeOn(customScheduler)) // Is it OK?
    .doOnNext(val -> System.out.println(attachWithTid("onNext(FlatMap) : " + val)))
    .subscribeOn(customScheduler)
    .observeOn(Schedulers.computation())
    .subscribe(System.out::println, (throwable -> releaseLock()), this::releaseLock);

waitForLock();
```

The result looks like below.

```bash
Thread has been created : CustomThread#1
Thread has been created : CustomThread#2
Thread has been created : CustomThread#3
Thread has been created : CustomThread#4
Thread has been created : CustomThread#5
Thread has been created : CustomThread#6
Thread has been created : CustomThread#7
Thread has been created : CustomThread#8
[Tid : Thread[CustomThread#2,5,main]] onNext(FlatMap) : 1
[Tid : Thread[CustomThread#2,5,main]] onNext(FlatMap) : 2
[Tid : Thread[CustomThread#2,5,main]] onNext(FlatMap) : 5
[Tid : Thread[CustomThread#2,5,main]] onNext(FlatMap) : 6
[Tid : Thread[CustomThread#2,5,main]] onNext(FlatMap) : 7
1
2
5
6
[Tid : Thread[CustomThread#2,5,main]] onNext(FlatMap) : 8
7
8
[Tid : Thread[CustomThread#2,5,main]] onNext(FlatMap) : 9
[Tid : Thread[CustomThread#2,5,main]] onNext(FlatMap) : 10
9
10
[Tid : Thread[CustomThread#3,5,main]] onNext(FlatMap) : 3
3
[Tid : Thread[CustomThread#5,5,main]] onNext(FlatMap) : 4
4
```
In the above code, you can be noticed that there are 8 threads created and scheduled by thread pool executor.
You can set your custom scheduler like this way.
RxJava cannot pin threads because it has no control over independently created threads in an Executor.
(You can barely mimic the sequential scheduler as implement single thread pool executor)

`Schedulers.immediate()` is a special scheduler that invokes a task within the client thread.
It means the calling thread will be blocked to subscribe from this observable.
There are only few cases to use this scheduler. For instance, If some of an API requires scheduler as its parameter,
But you don't want it to be asynchronous.

`Schedulers.trampoline()` is very similar to `Schedulers.immediate()` because it also schedules tasks in the same thread.
 However this scheduler schedules upcoming task after previous tasks complete.
 Look at the below code snippet.
 
 ```java
 prepareLock();
 
Observable.range(1, 10)
    .flatMap(value -> Observable.create((ObservableOnSubscribe<Integer>)observer -> {
        try {
            Thread.sleep((10 - value) * 100);
            observer.onNext(value);
            observer.onComplete();
        } catch (Throwable throwable) {
            observer.onError(throwable);
        }
    }).subscribeOn(Schedulers.io()))
//  }).subscribeOn(Schedulers.trampoline()))
    .observeOn(Schedulers.computation())
    .subscribe(val -> System.out.println(attachWithTid("val : " + val)),
        (throwable -> releaseLock()),
        this::releaseLock);

waitForLock();

```
In the above code, we use `Scheduler.io()` scheduler for FlatMap scheduling and modify the emission order by 
applying different delay for each item. Below is the result.

```bash
[Tid : Thread[RxCachedThreadScheduler-10,5,main]] doOnNext : 10
[Tid : Thread[RxCachedThreadScheduler-9,5,main]] doOnNext : 9
[Tid : Thread[RxCachedThreadScheduler-8,5,main]] doOnNext : 8
[Tid : Thread[RxCachedThreadScheduler-7,5,main]] doOnNext : 7
[Tid : Thread[RxCachedThreadScheduler-6,5,main]] doOnNext : 6
[Tid : Thread[RxCachedThreadScheduler-5,5,main]] doOnNext : 5
[Tid : Thread[RxCachedThreadScheduler-4,5,main]] doOnNext : 4
[Tid : Thread[RxCachedThreadScheduler-3,5,main]] doOnNext : 3
[Tid : Thread[RxCachedThreadScheduler-2,5,main]] doOnNext : 2
[Tid : Thread[RxCachedThreadScheduler-1,5,main]] doOnNext : 1
```
As we previously intended, the order of emitting sequence is inverted.

In this point, uncomment the line that uses trampoline scheduler and comment above of the line.
And then, run the code.
```bash
[Tid : Thread[main,5,main]] doOnNext : 1
[Tid : Thread[main,5,main]] doOnNext : 2
[Tid : Thread[main,5,main]] doOnNext : 3
[Tid : Thread[main,5,main]] doOnNext : 4
[Tid : Thread[main,5,main]] doOnNext : 5
[Tid : Thread[main,5,main]] doOnNext : 6
[Tid : Thread[main,5,main]] doOnNext : 7
[Tid : Thread[main,5,main]] doOnNext : 8
[Tid : Thread[main,5,main]] doOnNext : 9
[Tid : Thread[main,5,main]] doOnNext : 10
```
As you can see, the `trampoline()` scheduler queued the sequence of event and emit a event after previous one complete.


```Scheduler.test()``` is used only for testing purposes.
We well take a look at this scheduler later.
 
#### Scheduler implementation details

RxJava provides abstraction of scheduler and worker model and it is looks like below.

Scheduler
```java
public abstract class Scheduler {
    /**
     * Retrieves or creates a new {@link Scheduler.Worker} that represents serial execution of actions.
     * When work is completed it should be unsubscribed using {@link Scheduler.Worker#dispose()}.
     * Work on a {@link Scheduler.Worker} is guaranteed to be sequential.
     *
     * @return a Worker representing a serial queue of actions to be executed
     */
    @NonNull
    public abstract Worker createWorker();
    /**
     * Returns the 'current time' of the Scheduler in the specified time unit.
     * @param unit the time unit
     * @return the 'current time'
     * @since 2.0
     */
    public long now(@NonNull TimeUnit unit) {
        return unit.convert(System.currentTimeMillis(), TimeUnit.MILLISECONDS);
    }
    
     /**
     * Allows the Scheduler instance to start threads
     * and accept tasks on them.
     * <p>Implementations should make sure the call is idempotent and thread-safe.
     * @since 2.0
     */
    public void start() {
    
    }
    
    /**
     * Instructs the Scheduler instance to stop threads
     * and stop accepting tasks on any outstanding Workers.
     * <p>Implementations should make sure the call is idempotent and thread-safe.
     * @since 2.0
     */
    public void shutdown() {
    
    }
}
```
Worker
```java
public abstract static class Worker implements Disposable {
    /**
     * Schedules a Runnable for execution without delay.
     * The default implementation delegates to {@link #schedule(Runnable, long, TimeUnit)}.
     * @param run Runnable to schedule
     * @return a Disposable to be able to unsubscribe the action (cancel it if not executed)
     */
    @NonNull
    public Disposable schedule(@NonNull Runnable run) {
        return schedule(run, 0L, TimeUnit.NANOSECONDS);
    }
    
    /**
     * Schedules an Runnable for execution at some point in the future.
     * <p>
     * Note to implementors: non-positive {@code delayTime} should be regarded as non-delayed schedule, i.e.,
     * as if the {@link #schedule(Runnable)} was called.
     *
     * @param run
     *            the Runnable to schedule
     * @param delay
     *            time to wait before executing the action; non-positive values indicate an non-delayed
     *            schedule
     * @param unit
     *            the time unit of {@code delayTime}
     * @return a Disposable to be able to unsubscribe the action (cancel it if not executed)
     */
    @NonNull
    public abstract Disposable schedule(@NonNull Runnable run, long delay, @NonNull TimeUnit unit);
    
    /**
     * Returns the 'current time' of the Worker in the specified time unit.
     * @param unit the time unit
     * @return the 'current time'
     * @since 2.0
     */
    public long now(@NonNull TimeUnit unit) {
        return unit.convert(System.currentTimeMillis(), TimeUnit.MILLISECONDS);
    }
}

```

As an Android application developer, you might know that UI update is not permitted on the worker thread.
So, you might used to post result to an handler for refreshing UI with the result.
RxAndroid provides the UI thread scheduler called AndroidRxScheduler.
And the detail implementation looks like below. (It uses LooperScheduler internally)


```java
class LooperScheduler extends Scheduler {
    private final Handler handler;

    LooperScheduler(Looper looper) {
        handler = new Handler(looper);
    }

    LooperScheduler(Handler handler) {
        this.handler = handler;
    }

    @Override
    public Worker createWorker() {
        return new HandlerWorker(handler);
    }

    static class HandlerWorker extends Worker {
        private final Handler handler;
        private final RxAndroidSchedulersHook hook;
        private volatile boolean unsubscribed;

        HandlerWorker(Handler handler) {
            this.handler = handler;
            this.hook = RxAndroidPlugins.getInstance().getSchedulersHook();
        }

        @Override
        public void unsubscribe() {
            unsubscribed = true;
            handler.removeCallbacksAndMessages(this /* token */);
        }

        @Override
        public boolean isUnsubscribed() {
            return unsubscribed;
        }

        @Override
        public Subscription schedule(Action0 action, long delayTime, TimeUnit unit) {
            if (unsubscribed) {
                return Subscriptions.unsubscribed();
            }

            action = hook.onSchedule(action);

            ScheduledAction scheduledAction = new ScheduledAction(action, handler);

            Message message = Message.obtain(handler, scheduledAction);
            message.obj = this; // Used as token for unsubscription operation.

            handler.sendMessageDelayed(message, unit.toMillis(delayTime));

            if (unsubscribed) {
                handler.removeCallbacks(scheduledAction);
                return Subscriptions.unsubscribed();
            }

            return scheduledAction;
        }

        @Override
        public Subscription schedule(final Action0 action) {
            return schedule(action, 0, TimeUnit.MILLISECONDS);
        }
    }

    static final class ScheduledAction implements Runnable, Subscription {
        private final Action0 action;
        private final Handler handler;
        private volatile boolean unsubscribed;

        ScheduledAction(Action0 action, Handler handler) {
            this.action = action;
            this.handler = handler;
        }

        @Override public void run() {
            try {
                action.call();
            } catch (Throwable e) {
                // nothing to do but print a System error as this is fatal and there is nowhere else to throw this
                IllegalStateException ie;
                if (e instanceof OnErrorNotImplementedException) {
                    ie = new IllegalStateException("Exception thrown on Scheduler.Worker thread. Add `onError` handling.", e);
                } else {
                    ie = new IllegalStateException("Fatal Exception thrown on Scheduler.Worker thread.", e);
                }
                RxJavaPlugins.getInstance().getErrorHandler().handleError(ie);
                Thread thread = Thread.currentThread();
                thread.getUncaughtExceptionHandler().uncaughtException(thread, ie);
            }
        }

        @Override public void unsubscribe() {
            unsubscribed = true;
            handler.removeCallbacks(this);
        }

        @Override public boolean isUnsubscribed() {
            return unsubscribed;
        }
    }
}

```

The most important thing you have to know about this scheduler is HandlerWorker.
Handler worker has its own handler object that uses main thread queue.
So, when an event is asked to schedule, It posts the event to the main queue using the handler.
 
#### Subscription
There are various subclass of Subscription class in RxJava. One of the frequently used subscription is CompositeSubscription.
(In RxJava 2.0, They are Disposable and CompositeDisposable)
You can use this CompositeSubscription to unsubscribe from all of related subscription at once.

#### Declarative Subscription with subscribeOn()
subscribe() by default uses the client thread.
If you provide `subscribeOn()` operator to an observable, the observable chains's onSubscribe will be called on the scheduler's thread.
Below code snippet demonstrates an observable without any schedulers.
```java
System.out.println(attachWithTid("Starting"));

Observable<Integer> observable = Observable.create(emitter -> {
    emitter.onNext(1);
    emitter.onNext(2);
    emitter.onNext(3);
    emitter.onComplete();
});

System.out.println(attachWithTid("Created"));

observable.subscribe(
    val -> System.out.println(attachWithTid("onNext " + val)),
    throwable -> {},
    () -> System.out.println(attachWithTid("onComplete")));

System.out.println(attachWithTid("Exiting"));
```
As you may know, the result looks like below.

```bash
[Tid : Thread[main,5,main]] Starting
[Tid : Thread[main,5,main]] Created
[Tid : Thread[main,5,main]] onNext 1
[Tid : Thread[main,5,main]] onNext 2
[Tid : Thread[main,5,main]] onNext 3
[Tid : Thread[main,5,main]] onComplete
[Tid : Thread[main,5,main]] Exiting
```

But if we provide a scheduler as using the `subscribeOn()` operator, the result is not the same with this one.
Below is the changed code and result.

```java
prepareLock();

System.out.println(attachWithTid("Starting"));

Observable<Integer> observable = Observable.create(emitter -> {
    emitter.onNext(1);
    emitter.onNext(2);
    emitter.onNext(3);
    emitter.onComplete();
});

System.out.println(attachWithTid("Created"));

observable = observable.subscribeOn(Schedulers.io());

observable.subscribe(
    val -> System.out.println(attachWithTid("onNext " + val)),
    throwable -> releaseLock(),
    () -> {System.out.println(attachWithTid("onComplete")); releaseLock();});

System.out.println(attachWithTid("Exiting"));

waitForLock();

```

```bash
[Tid : Thread[main,5,main]] Starting
[Tid : Thread[main,5,main]] Created
[Tid : Thread[main,5,main]] Exiting
[Tid : Thread[RxCachedThreadScheduler-1,5,main]] onNext 1
[Tid : Thread[RxCachedThreadScheduler-1,5,main]] onNext 2
[Tid : Thread[RxCachedThreadScheduler-1,5,main]] onNext 3
[Tid : Thread[RxCachedThreadScheduler-1,5,main]] onComplete
```
As you see, the caller thread has been finished before the subscription. (So, we used lock for testing.)
It's not that difficult to understand because these are things that we've already used.

`subscribeOn()` operator is rarely used in the entirely reactive software stacks because most of observables are already asynchronous.
It is actually useful when you retrofit existing application.

#### subscribeOn() concurrency and behavior
If two invocations of the subscribeOn() appear between Observable and subscribe(), subscribeOn() which is closest to an source observable wins.
So, client code can not override source observable's scheduler.

```java
prepareLock();

Scheduler schedulerA = Schedulers.from(createFixedExecutor("Scheduler-A", 5, 5));
Scheduler schedulerB = Schedulers.from(createFixedExecutor("Scheduler-B", 5, 5));

Observable.range(0, 10)
    .filter(val -> val > 3)
    .subscribeOn(schedulerA)
    .filter(val -> val % 2 == 0)
    .subscribeOn(schedulerB)
    .subscribe(
        val -> System.out.println(attachWithTid("onNext " + val)),
        throwable -> releaseLock(),
        () -> {System.out.println(attachWithTid("onComplete")); releaseLock();});

waitForLock();

```
In the above code, Observable chains specifies two `subscribeOn()` operator and some filters.
And the result is like below.
```bash
Executor(Scheduler-B)#1 has been created.
Executor(Scheduler-A)#1 has been created.
[Tid : Thread[Executor(Scheduler-A)#1,5,main]] onNext 4
[Tid : Thread[Executor(Scheduler-A)#1,5,main]] onNext 6
[Tid : Thread[Executor(Scheduler-A)#1,5,main]] onNext 8
[Tid : Thread[Executor(Scheduler-A)#1,5,main]] onComplete
```
No matter what other operators we use, the closest **scheduler** from source observable is applied.
In addition, there is one thing you have to know.
Look at the first line of result. Scheduler-B was actually used for the scheduling.
It means, multiple subscribeOn() are not only ignored, but also introduce small overhead.

Now, if you add more operators to the above observable, how many threads will be used?
In the above case, It's just one of the scheduler-A's.
As I already told you several times, an observable doesn't care about the concurrency.
And entire chain of an observable will be scheduled on a worker.

Imagine, you have a blocking API that is a little heavy and you have to call that API several times at ones and then reduce the result.
For fun, I prepare an interesting example.

Now, we have a map that is sized 10000 x 10000. And there are some treasures hidden.
You can find the treasure like this.
```java
prepareLock();

final int mapWidth = 10000;
final int mapHeight = 10000;
final int treasureHunterCount = 10;
final int sectionLengthForTreasureHunter = mapHeight / treasureHunterCount;

// Prepare treasures
char treasureMap[][] = new char[mapWidth][mapHeight];
setTreasures(treasureMap); // Set some treasures hidden

Observable.range(0, treasureHunterCount)
    .map(val -> new Range(
        val * sectionLengthForTreasureHunter,
        (sectionLengthForTreasureHunter + val * sectionLengthForTreasureHunter) - 1))
    .flatMap(
        range -> Observable.range(range.a, range.b - range.a + 1)
            .flatMap(x -> Observable.range(0, mapWidth)
                            .map(y -> new Point(x, y))
                    )
            .filter(point -> treasureMap[point.x][point.y] == '*'))
    .subscribe(
        val -> System.out.println(attachWithTid("Found a treasure at " + val)),
        throwable -> releaseLock(),
        () -> {System.out.println(attachWithTid("onComplete")); releaseLock();});


waitForLock();

```
We are going to search each point from [0, 0] to [9999, 9999] on the map and we have 10 treasure hunter.
So, we are going to divide the map by the number of them.
After the dividing process, each hunter will search the section he is acquired and report the point where a treasure is buried
when he find some.
For the detail implementation, click this link.
[TestCase](https://github.com/myungpyo/study-rxjava2/blob/master/app/src/test/java/com/smp/rx2playground/ThreadingTest.java)

The result looks like below.
```bash
[Tid : Thread[main,5,main]] Found a treasure at X : 10 Y : 8
[Tid : Thread[main,5,main]] Found a treasure at X : 100 Y : 10
[Tid : Thread[main,5,main]] Found a treasure at X : 1200 Y : 50
[Tid : Thread[main,5,main]] Found a treasure at X : 3200 Y : 1110
[Tid : Thread[main,5,main]] Found a treasure at X : 5610 Y : 300
[Tid : Thread[main,5,main]] Found a treasure at X : 7231 Y : 3300
[Tid : Thread[main,5,main]] Found a treasure at X : 7710 Y : 2600
[Tid : Thread[main,5,main]] Found a treasure at X : 8123 Y : 5000
[Tid : Thread[main,5,main]] Found a treasure at X : 8888 Y : 7777
[Tid : Thread[main,5,main]] Found a treasure at X : 9103 Y : 9864
[Tid : Thread[main,5,main]] onComplete
```

Oops, the treasure hunters don't work concurrently. Just one of our hunters works even though there are 10 hunters.
Let's apply schedulers for the `flatMap()` operator.

```java
prepareLock();

final int mapWidth = 10000;
final int mapHeight = 10000;
final int treasureHunterCount = 10;
final int sectionLengthForTreasureHunter = mapHeight / treasureHunterCount;

char treasureMap[][] = new char[mapWidth][mapHeight];
setTreasures(treasureMap);

Scheduler treasureHunter = createFixedScheduler("TreasureHunterPool", treasureHunterCount, treasureHunterCount);

Observable.range(0, treasureHunterCount)
    .map(val -> new Range(
        val * sectionLengthForTreasureHunter,
        (sectionLengthForTreasureHunter + val * sectionLengthForTreasureHunter) - 1))
    .flatMap(
        range -> Observable.range(range.a, range.b - range.a + 1)
            .flatMap(x -> Observable.range(0, mapWidth)
                            .map(y -> new Point(x, y))
                            .subscribeOn(treasureHunter)
                    )
            .filter(point -> treasureMap[point.x][point.y] == '*'))
    .subscribe(
        val -> System.out.println(attachWithTid("Found a treasure at " + val)),
        throwable -> releaseLock(),
        () -> {System.out.println(attachWithTid("onComplete")); releaseLock();});


waitForLock();

```

Look below result.

```bash
Executor(TreasureHunterPool)#1 has been created.
Executor(TreasureHunterPool)#2 has been created.
Executor(TreasureHunterPool)#3 has been created.
Executor(TreasureHunterPool)#4 has been created.
Executor(TreasureHunterPool)#5 has been created.
[Tid : Thread[Executor(TreasureHunterPool)#2,5,main]] Found a treasure at X : 10 Y : 8
[Tid : Thread[Executor(TreasureHunterPool)#2,5,main]] Found a treasure at X : 100 Y : 10
[Tid : Thread[Executor(TreasureHunterPool)#1,5,main]] Found a treasure at X : 1200 Y : 50
[Tid : Thread[Executor(TreasureHunterPool)#3,5,main]] Found a treasure at X : 3200 Y : 1110
[Tid : Thread[Executor(TreasureHunterPool)#5,5,main]] Found a treasure at X : 5610 Y : 300
[Tid : Thread[Executor(TreasureHunterPool)#5,5,main]] Found a treasure at X : 7231 Y : 3300
[Tid : Thread[Executor(TreasureHunterPool)#5,5,main]] Found a treasure at X : 7710 Y : 2600
[Tid : Thread[Executor(TreasureHunterPool)#2,5,main]] Found a treasure at X : 8123 Y : 5000
[Tid : Thread[Executor(TreasureHunterPool)#4,5,main]] Found a treasure at X : 9103 Y : 9864
[Tid : Thread[Executor(TreasureHunterPool)#2,5,main]] Found a treasure at X : 8888 Y : 7777
[Tid : Thread[Executor(TreasureHunterPool)#5,5,main]] onComplete
```

Now, two or more hunters work for searching treasure.
Maybe we should fire some hunters because we don't need them. :)

In short,
* Observable without any Scheduler works like a single-threaded program with blocking method calls passing data between one another.
* Observable with a single subscribeOn() is like starting a big task in the back‐ ground Thread. The program within that Thread is still sequential, but at least it runs in the background.
* Observable using flatMap() where each internal Observable has subscribeOn() works like ForkJoinPool from java.util.concurrent, where each sub‐ stream is a fork of execution and flatMap() is a safe join stage.

#### Batching requests using groupBy()
When you want to make reduce values within some groups, you can use `groupBy()` operator.
In the above example, If you just want to know about what kind of treasure are there and how many does each kind have, you can use groupBy operator like below.
 
```java
prepareLock();

final int mapWidth = 10000;
final int mapHeight = 10000;
final int treasureHunterCount = 10;
final int sectionLengthForTreasureHunter = mapHeight / treasureHunterCount;

char treasureMap[][] = new char[mapWidth][mapHeight];
setTreasures(treasureMap);

Scheduler treasureHunter = createFixedScheduler("TreasureHunterPool", treasureHunterCount, treasureHunterCount);

Observable.range(0, treasureHunterCount)
    .map(val -> new Range(
        val * sectionLengthForTreasureHunter,
        (sectionLengthForTreasureHunter + val * sectionLengthForTreasureHunter) - 1))
    .flatMap(
        range -> Observable.range(range.a, range.b - range.a + 1)
            .flatMap(x -> Observable.range(0, mapWidth)
                            .map(y -> new Point(x, y))
                            .subscribeOn(treasureHunter)
                    )
            .filter(point -> treasureMap[point.x][point.y] != 0))
    .groupBy(point -> treasureMap[point.x][point.y])
    .compose(groups -> toObservable(groups,
        keyCountPair -> new TreasureInfo(keyCountPair.first, keyCountPair.second)))
    .subscribe(
        val -> System.out.println(attachWithTid("Found a treasure at " + val)),
        throwable -> releaseLock(),
        () -> {System.out.println(attachWithTid("onComplete")); releaseLock();});


waitForLock();
```

`toObservable()` operator in the above example looks like below. 

```java
private <Key, Obj, Result> ObservableSource<Result> toObservable(
    Observable<GroupedObservable<Key, Obj>> upstream,
    Function<Pair<Key, Long>, Result> mapper) {

    return upstream.flatMap(grouped -> Observable.create(emitter -> grouped
        .count()
        .map(quantity -> mapper.apply(new Pair<>(grouped.getKey(), quantity)))
        .subscribe(treasureInfo -> {
                emitter.onNext(treasureInfo);
                emitter.onComplete();
            },
            emitter::onError)));
}
```

See, below result.
```bash
Executor(TreasureHunterPool)#1 has been created.
Executor(TreasureHunterPool)#2 has been created.
Executor(TreasureHunterPool)#3 has been created.
Executor(TreasureHunterPool)#4 has been created.
Executor(TreasureHunterPool)#5 has been created.
[Tid : Thread[Executor(TreasureHunterPool)#1,5,main]] Found a treasure at name : * quantity : 7
[Tid : Thread[Executor(TreasureHunterPool)#1,5,main]] Found a treasure at name : + quantity : 2
[Tid : Thread[Executor(TreasureHunterPool)#1,5,main]] Found a treasure at name : - quantity : 1
[Tid : Thread[Executor(TreasureHunterPool)#1,5,main]] onComplete
```

As we intended, each treasure hunter report us the kind and count of treasure.


#### Declarative concurrency with observeOn()
`subscribeOn()` operator controls what thread should execute the lambda that is passed as an argument of `Observable.create()` method.
Conversely, `observeOn()` operator controls what thread should execute download stream operator.
As a result, you should use `subscribeOn()` operator just once in an observable chain. On the contrary, you can use `observeOn()` operator
as many times as you want.

Normally, in reactive stacked production code, you will seldom use these operators. But in some cases such as Android or Some platforms
which is related with UI thread, you might use these operators frequently. At that time, remember this.

Use `subscribeOn()` operator near the Observable.create() and `observeOn()` operator near the subscribe.

