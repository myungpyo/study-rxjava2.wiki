### Anatomy
Observable<T> is similar in many ways to Iterable<T>. For example, both are dealing with various type of events or stream.
And they, also, have the way to notify their termination event to the caller.
However, while Observable<T> emits its data actively, Iterable<T> only emits its data when it is requested.

Defines Observable's event emittion
(* : 0 or more event , ? : one of the target event set)
OnNext* (OnCompleted | OnError)?

|    RegExp             |  Replacement  |     Meaning                                                                   |
|:----------------------|:--------------|:------------------------------------------------------------------------------|
| OnNext OnComplete     | Single        | Finished with emitting only 1 value                                           |
| OnNext+ OnComplete    | -             | Finished with emitting several values                                         |
| OnNext+               | -             | Running infinitely with emitting values                                       |
| OnCompleted | onError | Completion    | Observable for just checking whether it fails or not                          |
| onNext+ onError       | -             | Running infinitely with emitting values, But emitting fail event when it fails|


### Subscribing observable
Basically, Observable doesn't emit any event until it is subscribed.
```java
Observable<Integer> randomNumberGenerator = ...

randomNumberGenerator.subscribe(generatedNum -> System.out::println);
```
In the above example, Observable publishes random integer data to subscriber continuously.
RX Java defines that its callback events such as onNext(), onComplete() and onError() must be called in a single thread.
The subscribe() method for subscribing observable is overloaded in many ways like below.

```java
// Ignore all of events including onNext(). Wrapped exception called OnErrorNotImplementedException will be thrown when error occurred.
Disposable subscribe();
// Receive data through onNext() event. Wrapped exception called OnErrorNotImplementedException will be thrown when error occurred.
Disposable subscribe(Consumer<? super T> onNext);
// Receive data through onNext() event. Error is notified to onError() event consumer.
Disposable subscribe(Consumer<? super T> onNext, Consumer<? super Throwable> onError);
// Receive data through onNext() event. Exception is transferred to onError event consumer when error occurred or onComplete event consumer receives complete event.
Disposable subscribe(Consumer<? super T> onNext, Consumer<? super Throwable> onError, Action onComplete);
// Receive data through onNext() event. Exception is transferred to onError event consumer when error occurred or onComplete event consumer receives complete event.
// Disposable is transferred to onSubscribe event consumer. You can dispose this observable using this.
Disposable subscribe(Consumer<? super T> onNext, Consumer<? super Throwable> onError, Action onComplete, Consumer<? super Disposable> onSubscribe);
// Receive all the observable events.
void subscribe(Observer<? super T> observer);
```

### Callback controlling with Subscription and Subscriber<T>
Basically, Observable can have one or more subscribers.
```java
Subscription subscription =
            randomNumberGenerator.subscribe(System.out::println);
//...
subscription.unsubscribe();
```
In the above example, you can find Subscription type that hasn't seen ever before. You will receive Subscription as a result of calling subscribe() method for subscribing observable.
And you can unsubscribe from an Observable as calling unsubscribe() method.

======
<div class="compat-warn">
!! RxJava 2.0 Compatibility !!
</div>
From RxJava 2.0, you receive Disposable instead of Subscription.

|             | 구독 해제       | 구독 해제 확인       |
|:------------|:--------------|:-----------------|
|Subscription | unsubscribe() | isUnsubscribed() |
|Disposible   | dispose()     | isDisposed()     |
======

In the case that you don't want to receive more events, you should call unsubscribe() method to unsubscribe from it.
It will help you save system memory and prevent from using unnecessary computation power.


Another way to release observable is unsubscribe through Subscriber while you are subscribing to it.
```java
Subscriber<Integer> subscriber = new Subscriber<Integer>() {
    @Override
    public void onNext(Integer value) {
        if (value > 10) {
            unsubscribe();
        }
    }

    @Override
    public void onCompleted() {}

    @Override
    public void onError(Throwable e) { e.printStackTrace(); }
};
randomNumberGenerator.subscribe(subscriber);
```

======
<div class="compat-warn">
!! RxJava 2.0 Compatibility !!
</div>
From RxJava 2.0, You can use DisposableObserver instead of Subscriber.
(DisposableSubscriber has also been prepared for Flowable.)

[TestCase](https://github.com/myungpyo/study-rxjava2/blob/master/app/src/test/java/com/smp/rx2playground/DisposableObserverTest.java)

```java
DisposableObserver<Integer> observer = new DisposableObserver<Integer>() {
    @Override
    public void onNext(Integer integer) {
        if (integer > 5) {
            dispose();
            return;
        }
        System.out.println("Emitted : " + integer);
    }

    @Override
    public void onError(Throwable t) {
        System.out.println("onError : " + t.getMessage());
    }

    @Override
    public void onComplete() {
        System.out.println("onComplete");
    }
};

numberObservable.subscribe(observer);
```

======

### Create observable
In the most cases of using RxJava, you subscribe events from observable and modify subscribed events for some reason.
When you use external API which supports RxJava, you may focus on using operators to interact with observable.
But first, It is very important to know about what the observable really is and how to create the observable.

| Factory method | Description |
|:----|:----|
| Observable.just(value)     | Factory method that emits only one value and finish                  |
| Observable.from(values)    | Factory method that emits one or more values and finish              |
| Observable.range(from, n)  | Factory method that emits n values starts with from value            |
| Observable.empty()         | Factory method that finishes without any values                      |
| Observable.never()         | Factory method that doesn't emit any values. Used only for testing   |
| Observable.error()         | Factory method that emits only error event                           |

The observable which is made of above factory method will be executed on the same thread with subscriber.
Of course, the observable starts to emit its event when it is subscribed at first.
The observable that emits its event after it is subscribed is called 'Cold Observable'.
On the contrary, The observable that emits event regardless of subscribers is called 'Hot Observable'.


### Multiple subscription to observable.
A observable can be subscribed one or more times. At this time, Basically, new Subscription is created every time when it is subscribed.
You can check this fact more clearly to apply scheduler that will be mentioned later lesson.
To make the long story about scheduler in RxJava short, you can set the thread pool to execute observable or subscriber through adding some methods to the observable chain.
: observeOn(Scheduler), subscribeOn(Scheduler)

Like below example, The observable that emits 1 to 5 values will be executed on the scheduler's thread pool.
It uses two thread in the thread pool because it is subscribed 2 times.
(In the example, subscription is also occurred in the separated thread)

[TestCase](https://github.com/myungpyo/study-rxjava2/blob/master/app/src/test/java/com/smp/rx2playground/MultipleSubscribeTest.java)
```java
prepareLock(2);

Observable<Integer> numberObservable = Observable.create(subscriber -> {
    System.out.println(attachWithTid("Subscriber has been created."));
    for (int num = 1; num <= 5; num++) {
        if (subscriber.isDisposed()) {
            System.out.println("Emission has been disposed.");
            subscriber.onComplete();
            return;
        }
        subscriber.onNext(num);
    }
    subscriber.onComplete();
});

// Scheduler for Observable
numberObservable = numberObservable.observeOn(Schedulers.io());
// Scheduler for Subscriber
numberObservable = numberObservable.subscribeOn(Schedulers.computation());

/* CACHE will create just one subscription */
// numberObservable = numberObservable.cache();

// First subscribe
numberObservable.subscribe(
    val -> System.out.println(attachWithTid("S1 : subscribed : " + val)),
    error -> {
        attachWithTid("S1 : error occurred : " + error.getMessage());
        releaseLock();
    },
    () -> {
        attachWithTid("S1 : complete");
        releaseLock();
    });

// Second subscribe
numberObservable.subscribe(
    val -> System.out.println(attachWithTid("S2 : subscribed : " + val)),
    error -> {
        attachWithTid("S2 : error occurred : " + error.getMessage());
        releaseLock();
    },
    () -> {
        attachWithTid("S2 : complete");
        releaseLock();
    });

waitForLock();
```

The result of the above example is like below.

```bash
[Tid : Thread[RxComputationThreadPool-1,5,main]] Subscriber has been created.
[Tid : Thread[RxCachedThreadScheduler-1,5,main]] S1 : subscribed : 1
[Tid : Thread[RxCachedThreadScheduler-1,5,main]] S1 : subscribed : 2
[Tid : Thread[RxCachedThreadScheduler-1,5,main]] S1 : subscribed : 3
[Tid : Thread[RxCachedThreadScheduler-1,5,main]] S1 : subscribed : 4
[Tid : Thread[RxCachedThreadScheduler-1,5,main]] S1 : subscribed : 5
[Tid : Thread[RxComputationThreadPool-2,5,main]] Subscriber has been created.
[Tid : Thread[RxCachedThreadScheduler-2,5,main]] S2 : subscribed : 1
[Tid : Thread[RxCachedThreadScheduler-2,5,main]] S2 : subscribed : 2
[Tid : Thread[RxCachedThreadScheduler-2,5,main]] S2 : subscribed : 3
[Tid : Thread[RxCachedThreadScheduler-2,5,main]] S2 : subscribed : 4
[Tid : Thread[RxCachedThreadScheduler-2,5,main]] S2 : subscribed : 5
```

Like the above circumstance, If you use cache operator, you can guarantee that there is only one Subscriber creation even though the observable is subscribed two or more times.
the cache reuses the Subscriber which is created at first. In other words, It caches the events that is generated from the first subscriber
and transfer the total stream data to the new subscriber.
For this reason, It is not a good idea to use cache operation for infinite observable.
If you uncomment the code that uses cache operator in the above example, you can find the fact that the Subscriber is created only once and is shared between subscribers.


```bash
[Tid : Thread[RxComputationThreadPool-1,5,main]] Subscriber has been created.
[Tid : Thread[RxCachedThreadScheduler-1,5,main]] S1 : subscribed : 1
[Tid : Thread[RxCachedThreadScheduler-1,5,main]] S2 : subscribed : 1
[Tid : Thread[RxCachedThreadScheduler-1,5,main]] S1 : subscribed : 2
[Tid : Thread[RxCachedThreadScheduler-1,5,main]] S2 : subscribed : 2
[Tid : Thread[RxCachedThreadScheduler-1,5,main]] S1 : subscribed : 3
[Tid : Thread[RxCachedThreadScheduler-1,5,main]] S2 : subscribed : 3
[Tid : Thread[RxCachedThreadScheduler-1,5,main]] S1 : subscribed : 4
[Tid : Thread[RxCachedThreadScheduler-1,5,main]] S2 : subscribed : 4
[Tid : Thread[RxCachedThreadScheduler-1,5,main]] S1 : subscribed : 5
[Tid : Thread[RxCachedThreadScheduler-1,5,main]] S2 : subscribed : 5
```

### Observable that emits values infinitely
In real world, you can think of the infinite observable that emits temperature data from sensor or emits UI events from event queue.
우리는 아래와 같이 단순하게 무제한 정수를 방출하는 옵저버블을 생성할 수 있다.
For the testing purpose, you can create infinite observable that simply emits integers from 0.
```java
Observable<Integer> infiniteObservable = Observable.create(subscriber -> {
    System.out.println(attachWithTid("Subscriber has been created."));
    int num = 0;
    while (true) {
        subscriber.onNext(num++);
    }

    subscriber.onComplete();
    System.out.println(attachWithTid("Subscriber has been completed."));
});

```

However, It is not a good choice to use while(true) phrase. Because there is no reason to emit events continuously when there are no subscribers.
At this point, you can check whether there is at least one subscriber on this observable through isUnsubcribed(RX 2.0 : isDisposed) method.
So, followed example will be the better implementation.

```java
Observable<Integer> infiniteObservable = Observable.create(subscriber -> {
    System.out.println(attachWithTid("Subscriber has been created."));
    int num = 0;
    while (!subscriber.isDisposed()) {
        subscriber.onNext(num++);
    }

    subscriber.onComplete();
    System.out.println(attachWithTid("Subscriber has been completed."));
});
```

Surely if you subscribe from the infiniteObservable in this case, you don't have any chance to unsubscribe from it.
Because the observable will be executed on the same thread with the caller thread.
(Of course, you make the same test case with the observable that has own thread. But we can use scheduler because we already know what is scheduler)
The code that unsubscribe from the observable at the specific time is like below. And it is also applied some schedulers.

[TestCase](https://github.com/myungpyo/study-rxjava2/blob/master/app/src/test/java/com/smp/rx2playground/InfiniteObservableTest.java)
```java
prepareLock(1);

Observable<Integer> infiniteObservable = Observable.create(subscriber -> {
    System.out.println(attachWithTid("Subscriber has been created."));
    int num = 0;
    while (!subscriber.isDisposed()) {
        subscriber.onNext(num++);
    }

    subscriber.onComplete();
    System.out.println(attachWithTid("Subscriber has been completed."));
});

infiniteObservable = infiniteObservable.observeOn(Schedulers.computation());
infiniteObservable = infiniteObservable.subscribeOn(Schedulers.io());
infiniteObservable.subscribe(new DisposableObserver<Integer>() {
    @Override
    public void onNext(Integer val) {
        System.out.println(attachWithTid("onNext : " + val));

        if (val > 4) {
            dispose();
        }
    }

    @Override
    public void onError(Throwable e) {
        System.out.println(attachWithTid("onError : " + e.getMessage()));
        releaseLock();
    }

    @Override
    public void onComplete() {
        System.out.println(attachWithTid("onComplete"));
        releaseLock();
    }
});

waitForLock();
```

As you may be noticed, it is good practice to check whether a subscriber is still exists or not using isUnsubscribed() method.

Meanwhile, there is one more considerable case when we use infinite or long learning observable.
If you unsubscribe from an observable in some situation, is the observable canceled right away?
The result is not like that. Because although you are checking subscribed state every time onNext() method called in the observable,
it doesn't mean that you can interrupt current observable as soon as the observable is unsubscribed.
It means that you can interrupt observable when a onNext() event is called and there are no subscribers at all.

In this case, you can make the observable that can be interrupted as soon as being unsubscribed like below code.
It cleans up all the unnecessary resources when it receives the unsubscribed signal.

```java
Observable.create(new Observable.OnSubscribe<Integer>() {
    @Override
    public void call(final Subscriber<? super Integer> subscriber) {

        subscriber.add(Subscriptions.create(new Action0() {
            @Override
            public void call() {
                Thread.currentThread().interrupt();
            }
        }));

        while (!subscriber.isUnsubscribed()) {
            Thread.sleep(3000);
        }
    }
});
```

======
<div class="compat-warn">
!! RxJava 2.0 Compatibility !!
</div>
You can write the same code like below when you use RxJava 2.0 or above.
It registers Cancellable to receive the unsubscribed signal.

```java
prepareLock(1);

Observable<Integer> infiniteObservable = Observable.create(subscriber -> {
    System.out.println(attachWithTid("Subscriber has been created."));

    subscriber.setCancellable(() -> Thread.currentThread().interrupt());

    int num = 0;

    try {
        while (!subscriber.isDisposed()) {
            subscriber.onNext(num++);
            Thread.sleep(3000);
        }
        subscriber.onComplete();
        System.out.println(attachWithTid("Subscriber has been completed."));
    } catch (InterruptedException t) {
        if (!subscriber.isDisposed()) {
            subscriber.onError(t);
            System.out.println(attachWithTid("Subscriber has been interrupted"));
        }
    }
});

infiniteObservable = infiniteObservable.observeOn(Schedulers.computation());
infiniteObservable = infiniteObservable.subscribeOn(Schedulers.io());

infiniteObservable.subscribe(new DisposableObserver<Integer>() {
    @Override
    public void onNext(Integer val) {
        System.out.println(attachWithTid("onNext : " + val));

        if (val > 2) {
            dispose();
            releaseLock();
        }
    }

    @Override
    public void onError(Throwable e) {
        System.out.println(attachWithTid("onError : " + e.getMessage()));
        releaseLock();
    }

    @Override
    public void onComplete() {
        System.out.println(attachWithTid("onComplete"));
        releaseLock();
    }
});

waitForLock();
```
======

#### Observable that doesn't follow the contract
If an observable doesn't follow the contract and calls the onNext() event concurrently,
the client who uses this observable and doesn't know about the detail implementation of the observable can get a unexpected result.
However, you can avoid this situation as using serialize() operator.
It makes the wrongly implemented observable emit its event correctly ordered and guarantee onNext() event is not called after termination event such as onError() or onComplete().

#### Error propagation in the observable
When an error is occurred in a observable, you should raise onError() event to propagate the error to down stream rather than leaving it for a system error mechanism.
Generally, you can wrap around all the colde block in the observable with try-catch clause in order to do so.
And it is good way for error handling.

```java
Observable<Response> loadCommentList(int commentId) {
    return Observable.create(subscriber -> {
        try {
            subscriber.onNext(syncCommentListFromServer(commentId));
            subscriber.onCompleted();
        } catch (Exception e) {
            subscriber.onError(e);
    } });
}
```

### Timer and Interval
There are some operators who have its own thread even though client doesn't specify any scheduler.
Timer emits one long value after some delay.

[TestCase](https://github.com/myungpyo/study-rxjava2/blob/master/app/src/test/java/com/smp/rx2playground/TimerTest.java)

```java
prepareLock();

Observable.timer(2, TimeUnit.SECONDS)
    .subscribe(
        System.out::println,
        error -> releaseLock(),
        this::releaseLock);

waitForLock();
```

In addition, Interval create an Observable that emits a sequence of integers spaced by a given time interval.

[TestCase](https://github.com/myungpyo/study-rxjava2/blob/master/app/src/test/java/com/smp/rx2playground/IntervalTest.java)

```java
prepareLock();

Observable.interval(2, 1, TimeUnit.SECONDS)
    .subscribe(new DisposableObserver<Long>() {
        @Override
        public void onNext(Long val) {
            System.out.println(val);
            if (val > 4) {
                dispose();
                releaseLock();
            }
        }

        @Override
        public void onError(Throwable e) {
            releaseLock();
        }

        @Override
        public void onComplete() {
            releaseLock();
        }
    });

waitForLock();
```
In the above example, the observable emits long value every 1 second with 2 seconds initial delay.
And it is stopped when the variable 'val' is larger than 4.
This Interval can be used for polling a server periodically or refreshing a screen periodically.


### Cold and Hot observable
When does an Observable begin emitting its sequence of items? It depends on the Observable.
A “hot” Observable may begin emitting items as soon as it is created, and so any observer who later subscribes to that Observable may start observing the sequence somewhere in the middle.
A “cold” Observable, on the other hand, waits until an observer subscribes to it before it begins to emit items,
and so such an observer is guaranteed to see the whole sequence from the beginning.
In other words, an observable is independent from its subscriber.
The Observable.interval() mentioned above example is cold observable. It does not emit any value before it is subscribed,
and each subscribers have its own event stream if there are two or more subscribers in the observable.

It is important to distinguish cold and hot observable when you subscribe an observable.
Because a cold observable guarantee that you subscribe all the events in the stream, a hot observable does not.
There are various operators to change this hot observable's trait. It helps you don't misuse an observable to know this default behavior of an observable.

There is one more thing to know about Cold and Hot observable.
There are no dependencies between the time and the event in a cold observable because the set of events is created and transferred at the subscribed time.
On the contrary, there are string dependencies between the time and the event in a hot observable.
Because the event is occurred at the specific time even though there aren't any subscribers.

### Usecase (Escaping from callback hell)
When we develop an application, there essentially needs asynchronous functions.
Generally, The main thread of an application is used for processing UI events. The other threads are normally used for querying or modifying data from network or local storage.
This is because they cannot afford to interrupt UI events.
And, Mostly, you used to pass one or more callbacks to it because you want to show the result from the async operation to user.
Moreover, if you want to composit two or more async operation, you will meet the callback hell finally.


You can use an observable in a complex situation like above example.
In that case, consider below options.
- Return an observable instead of being injected callbacks.
 - It makes observable being subscribed multiple times.
 - It makes client can use some operators.
- Release unnecessary resources properly when there are not subscribers at all.
 - Check subscriber through isUnsubscribe method in the onNext() and onError() code block.
 - Add the callback that is created through Subscriptions.create() to subscriber in order to receive unsubscribed event right away.
- Remember that, Basically, the observable that uses network connection will establish network connection for each subscriber.


### rx.subjects.Subject
A Subject is a sort of bridge or proxy that is available in some implementations of ReactiveX that acts both as an observer
and as an Observable. Because it is an observer, it can subscribe to one or more Observables, and because it is an Observable,
it can pass through the items it observes by reemitting them, and it can also emit new items.

Because a Subject subscribes to an Observable, it will trigger that Observable to begin emitting items
(if that Observable is “cold” — that is, if it waits for a subscription before it begins to emit items).
This can have the effect of making the resulting Subject a “hot” Observable variant of the original “cold” Observable.

PublishSubject : PublishSubject emits to an observer only those items that are emitted by the source Observable(s) subsequent to the time of the subscription.
Note that a PublishSubject may begin emitting items immediately upon creation (unless you have taken steps to prevent this), and so there is a risk that one or more items may be lost between the time the Subject is created and the observer subscribes to it. If you need to guarantee delivery of all items from the source Observable, you’ll need either to form that Observable with Create so that you can manually reintroduce “cold” Observable behavior (checking to see that all observers have subscribed before beginning to emit items), or switch to using a ReplaySubject instead.
![PublishSubject](http://reactivex.io/documentation/operators/images/S.PublishSubject.png)

AsyncSubject : An AsyncSubject emits the last value (and only the last value) emitted by the source Observable, and only after that source Observable completes.
(If the source Observable does not emit any values, the AsyncSubject also completes without emitting any values.)
![AsyncSubject](http://reactivex.io/documentation/operators/images/S.AsyncSubject.png)

BehaviorSubject : When an observer subscribes to a BehaviorSubject, it begins by emitting the item most recently emitted by the source Observable (or a seed/default value if none has yet been emitted) and then continues to emit any other items emitted later by the source Observable(s).
![BehaviorSubject](http://reactivex.io/documentation/operators/images/S.BehaviorSubject.png)

ReplaySubject : ReplaySubject emits to any observer all of the items that were emitted by the source Observable(s), regardless of when the observer subscribes.
There are also versions of ReplaySubject that will throw away old items once the replay buffer threatens to grow beyond a certain size, or when a specified timespan has passed since the items were originally emitted.
If you use a ReplaySubject as an observer, take care not to call its onNext method (or its other on methods) from multiple threads, as this could lead to coincident (non-sequential) calls, which violates the Observable contract and creates an ambiguity in the resulting Subject as to which item or notification should be replayed first.
![ReplaySubject](http://reactivex.io/documentation/operators/images/S.ReplaySubject.png)


### ConnectedObservable
A Connectable Observable resembles an ordinary Observable, except that it does not begin emitting items when it is subscribed to, but only when its connect() method is called. In this way you can wait for all intended Subscribers to subscribe to the Observable before the Observable begins emitting items.

ConnectableObservable.connect( ) — instructs a Connectable Observable to begin emitting items
Observable.publish( ) — represents an Observable as a Connectable Observable
Observable.replay( ) — ensures that all Subscribers see the same sequence of emitted items, even if they subscribe after the Observable begins emitting the items
ConnectableObservable.refCount( ) — makes a Connectable Observable behave like an ordinary Observable

**You can implement multiple subscribers easily who share subscription each other through observable.publish().refCount().**

**You can create a stream eagerly before a subscriber is exist and make them share the stream each other through observable.publish().connect().**
![ConnectedObservable](https://github.com/ReactiveX/RxJava/wiki/images/rx-operators/publishConnect.png)
