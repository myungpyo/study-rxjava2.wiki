## Principle
**Imperative programming** is a programming paradigm that uses statements that change a program's state.<br/>
The term is often used in contrast to **declarative programming**, which focuses on what the program should accomplish without specifying how the program should achieve the result.

**Reactive functional programming** is an abstraction on top of imperative systems and it allows us to program asynchronous and event-driven use cases more easily.

To support receiving events via push, an Observable/Observer pair connect via subscription. The Observable represents the stream of data and can be subscribed to by an Observer
```java
interface Observable<T> {
    Subscription subscribe(Observer s)
}
```

The Observer can have three types of events pushed to it during subscription.

```java
interface Observer<T> {
    void onNext(T t)
    void onError(Throwable t)
    void onCompleted()
}
```
>Data via the **onNext()** function
 - might be called 0..1..Infinite times.

>Errors (Exception or Throwable) via the **onError()** function<br/>
>Stream completion via the **onCompleted()** function
 - Both are terminal events, meaning that only one of them can be called and only once.<br/>
 When this event is called, the observable stream is closed so that no further events can be transferred to it.


## Threads
Basically, Observable acts like a synchronous chaining calls unless you don't ask specific scheduler for asynchronous behavior.
```java
Observable.create(s -> {
    s.onNext("First data!");
    s.onNext("Second data!");
    s.onCompleted();
}).subscribe(data -> System.out.println(data));
```

In the above example, onNext() and onComplete() method is called in the same thread with the subscriber's. - Synchronous
This is intended design for various circumstances to deal with observable, such as composing observables which run on a different thread each other.

### Synchronous computation
RxJava mostly uses the large API of operators used to manipulate, combine, and transform stream data.
For instance, the operators like `map()`, `filter()` and `take()` are called and applied on the same thread with the caller method - `onNext()`

```java
Observable<Integer> o = Observable.create(s -> {
    s.onNext(1);
    s.onNext(2);
    s.onNext(3);
    s.onCompleted();
});
o.map(i -> i * 2) /* the same thread with onNext() */
 .filter(i -> i < 6) /* the same thread with onNext() */
 .subscribe(s -> System.out.println(s));
```

### Asynchronous computation

Operators can be executed on any thread. If you don't provide schedulers at all, operators lives on the same thread with the subscriber.
However, if you provide a scheduler for the operators, they are scheduled and executed on a scheduler's thread.
In this case, your subscriber will receive result on the same thread with the last operator's.

When you want to change the thread the result comes in, you can, also, provide the specific scheduler for subscription.

Following example demonstrates the case that you provide both of schedulers.

[TestCase](https://github.com/myungpyo/study-rxjava2/blob/master/app/src/test/java/com/smp/rx2playground/ThreadingTest.java)
```java
Observable<Integer> observable = Observable.create(subscriber -> {
    subscriber.onNext(1);
    subscriber.onNext(2);
    subscriber.onNext(3);
    subscriber.onNext(4);
    subscriber.onComplete();
});

observable
    .doOnNext(i -> {
        System.out.println(attachWithTid("doOnNext : " + i));
    })
    .filter(i -> i % 2 == 0)
    .map(i -> i * 2)
    .subscribeOn(Schedulers.computation())
    .observeOn(Schedulers.io())
    .subscribe(nextValue -> System.out.println(attachWithTid("subscribed : " + nextValue)),
        error -> {
            attachWithTid("error occurred : " + error.getMessage());
            stopWaitingForObservable();
        },
        () -> {
            attachWithTid("complete");
            stopWaitingForObservable();
        });

waitForObservable();
```
The result of above code would be like shown below.

```bash
[Tid : Thread[RxComputationThreadPool-1,5,main]] doOnNext : 1
[Tid : Thread[RxComputationThreadPool-1,5,main]] doOnNext : 2
[Tid : Thread[RxComputationThreadPool-1,5,main]] doOnNext : 3
[Tid : Thread[RxComputationThreadPool-1,5,main]] doOnNext : 4
[Tid : Thread[RxCachedThreadScheduler-1,5,main]] subscribed : 4
[Tid : Thread[RxCachedThreadScheduler-1,5,main]] subscribed : 8
```

You may be noticed that the thread names of operators and subscriber are different each other.
Operators were executed by the computation scheduler which uses ComputationThreadPool and Subscriber received the results from io scheduler which uses CachedThreadScheduler.

### Concurrency and Parallelism
Individual observable streams don't care about concurrency and/or parallelism.
Instead, they are achieved via composition of async Observables.
Concurrency means some tasks are executed by turns on a single core cpu. Of course, a task can be paused by scheduler for yielding execution time and resumed for the rest of logic.
Meanwhile, Parallelism means some tasks are executed simultaneously on its own cpu core.

However, the most important thing you should know in this section is observable must be concurrent. In other word, observable must only have single stream (thread) so that it provide its events like onNext(), onError() and onComplete() concurrently.
There are many reasons for that, but the most vital reason is that it is confusing for humans and not guarantee reasonable performance  not to keep concurrency in the observable stream.


### Lazy and Eager
Basically, observable is lazy because it emits stream data when it is subscribed to.
It helps you don't lose some data which is arrived before you subscribe to. In addition, you can reuse the observable - subscribe more than once - because of its lazyness.

### Push and Pull
Not like Iterable, observable pushed to onNext() function. (Iterable pulled out via onNext() function)
This is one of the most attractive parts of Reactive programming.
If you chain operators like follows, subscriber will only consume necessary items and be closed after the onComplete() event.

[TestCase](https://github.com/myungpyo/study-rxjava2/blob/master/app/src/test/java/com/smp/rx2playground/PushFunctionalityTest.java)
```java
Observable<Integer> numberObservable = Observable.create(subscriber -> {
    for (int num = 1; num <= 10; num++) {
        if (subscriber.isDisposed()) {
            System.out.println("Emission has been disposed.");
            subscriber.onComplete();
            return;
        }
        System.out.println("Emit : " + num);
        subscriber.onNext(num);
    }
    System.out.println("onComplete");
    subscriber.onComplete();
});

numberObservable
    .skip(2)
    .take(3)
    .map(value -> value * 2)
    .subscribe(System.out::println);
```

In the above example, the numberObservable only emits its data while the stream is opening.


### Cardinality
|              |      One             |  Many                   |
|:------------:|:---------------------|:------------------------|
| Synchronous  | T getData()          | Iterable<T> getData()   |
| Asynchronous | Future<T> getData()  | Observable<T> getData() |

Observable can handle a stream of events effectively. In contrast, Future does not.
For instance, Future doesn't know about the end of the stream. Because this one has been created only for one-shot async result.
Because of the same reason, Observable can handle multiple values that is subscribed from `Observable<Order> orders`.
But Future can only receive the multiple values at once like `Future<List<Order>> orders`. The fact that the observable processes event as received is very good part for the entire user experience.


### Composition
Combining futures can be implemented as zip() operator of Observable.
In this case, the combined result can be subscribed when all the source observables emit onComplete() event.
If you want to subscribe each source observable's value as soon as it is prepared, just use merge() or related flatMap() operator.
It will publish onNext() event each time the data is prepared so that you can use the result as soon as possible.


### Single
Most of REST API has 1:1 relationship with request and response. So the variety of states of observable is ,sometimes, cumbersome as developer.
In this case, you can use Single that is simplified version of observable which has only one emitting value.
You can subscribe this Single multiple times, compose with other single and even apply some operators because it acts like observable but not exactly observable.


### Completable
Completable has only onComplete() or onError() event without any onNext() event. (No result value)
It can be used when you do a task which is a type of Database DML - Data Manipulation Language - that is usually no return value, not like query.
The important thing for the completable is just whether the task is done or not.
Do not use null value for the observable. It has been prohibited since RxJava 2.x. It will raises exception like below.

```java
java.lang.NullPointerException: The item is null
at io.reactivex.internal.functions.ObjectHelper.requireNonNull(ObjectHelper.java:39)
at io.reactivex.Observable.just(Observable.java:2109)
at com.smp.rx2playground.PushFunctionalityTest.testPushFunctionality(PushFunctionalityTest.java:38)
at sun.reflect.NativeMethodAccessorImpl.invoke0(Native Method)
at sun.reflect.NativeMethodAccessorImpl.invoke(NativeMethodAccessorImpl.java:62)
at sun.reflect.DelegatingMethodAccessorImpl.invoke(DelegatingMethodAccessorImpl.java:43)
```

### Summary
**Completion** for the 1:0 cardinality<br/>
**Single** for the 1:1 cardinality<br/>
**Observable** for the 1:N cardinality<br/>

