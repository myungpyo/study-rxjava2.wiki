### Flow control and Backpressure

Sometimes, there is a need to control the amount of data from upstream
because downstream is incapable of processing all of the data from up.

In this case, we can deal with this problems as using some builtin operators or custom backpressure.

- Various flow-control mechanisms such as sampling and batching are imple‐ mented via built-in operators
- Subscribers can propagate their demand and request only as many items as they can process by using a feedback channel known as backpressure.

Let's take a look at what sampling operator can do.
[TestCase](https://github.com/myungpyo/study-rxjava2/blob/master/app/src/test/java/com/smp/rx2playground/SampleTest.java)
 
```java
PM10 defaultPM10 = new PM10(0);
PM2_5 defaultPM25 = new PM2_5(0);

prepareLock();
prepareElapsedTime();

Observable.zip(
    startTemperatureSensor(), // every 200 ms
    startHumiditySensor(), // every 500 ms
    ((temperature, humidity) -> new AirQuality(temperature, humidity, defaultPM10, defaultPM25)))
    .sample(1, TimeUnit.SECONDS)
    .take(10)
    .subscribe(
        (val) -> System.out.println(attachWithElapsedTime(val.toString())),
        throwable -> releaseLock(),
        this::releaseLock);

waitForLock();

```

The result looks like below.

```bash
[Time : 1190ms] Temperature : 30.5 C, Humidity : 80.7 %, PM10 : 0, PM2.5 : 0
[Time : 996ms] Temperature : 23.1 C, Humidity : 69.3 %, PM10 : 0, PM2.5 : 0
[Time : 1000ms] Temperature : 23.3 C, Humidity : 60.8 %, PM10 : 0, PM2.5 : 0
[Time : 1000ms] Temperature : 17.8 C, Humidity : 30.4 %, PM10 : 0, PM2.5 : 0
[Time : 998ms] Temperature : 10.6 C, Humidity : 82.6 %, PM10 : 0, PM2.5 : 0
[Time : 1001ms] Temperature : 37.8 C, Humidity : 98.3 %, PM10 : 0, PM2.5 : 0
[Time : 1002ms] Temperature : 37.9 C, Humidity : 91.4 %, PM10 : 0, PM2.5 : 0
[Time : 999ms] Temperature : 11.7 C, Humidity : 94.0 %, PM10 : 0, PM2.5 : 0
[Time : 998ms] Temperature : 33.2 C, Humidity : 46.0 %, PM10 : 0, PM2.5 : 0
[Time : 1003ms] Temperature : 0.3 C, Humidity : 80.3 %, PM10 : 0, PM2.5 : 0
```

In the above example, we are observing two sensors, temperature and humidity sensor, concurrently.
After that, we observe the zipped result, AirQuality, per every second using `sample()` operator.
(For the testing purpose, we only take 10 result from the upstream which is essentially infinite.)

In addition, you can create your own sampler and provide it as a parameter for the operator.


```java
private Observable<Long> cpuIdleSampler() {
    return Observable.interval(0, 1, TimeUnit.SECONDS)
        .filter(value -> value % 3 == 0);
}
```

Above code snippet demonstrates mock sampler which assumes that the cpu will be idle per every 3 seconds.

```java
PM10 defaultPM10 = new PM10(0);
PM2_5 defaultPM25 = new PM2_5(0);

prepareLock();
prepareElapsedTime();

Observable.zip(
    startTemperatureSensor(),
    startHumiditySensor(),
    ((temperature, humidity) -> new AirQuality(temperature, humidity, defaultPM10, defaultPM25)))
    .sample(cpuIdleSampler())
    .take(10)
    .subscribe(
        (val) -> System.out.println(attachWithElapsedTime(val.toString())),
        throwable -> releaseLock(),
        this::releaseLock);

waitForLock();

```

Below is the result.

```bash
[Time : 3243ms] Temperature : 35.3 C, Humidity : 81.2 %, PM10 : 0, PM2.5 : 0
[Time : 2997ms] Temperature : 26.6 C, Humidity : 96.8 %, PM10 : 0, PM2.5 : 0
[Time : 3000ms] Temperature : 21.3 C, Humidity : 55.6 %, PM10 : 0, PM2.5 : 0
[Time : 2999ms] Temperature : 7.4 C, Humidity : 53.1 %, PM10 : 0, PM2.5 : 0
[Time : 3000ms] Temperature : 21.5 C, Humidity : 12.3 %, PM10 : 0, PM2.5 : 0
[Time : 3000ms] Temperature : 36.9 C, Humidity : 15.3 %, PM10 : 0, PM2.5 : 0
[Time : 2999ms] Temperature : 18.5 C, Humidity : 80.0 %, PM10 : 0, PM2.5 : 0
[Time : 3000ms] Temperature : 28.3 C, Humidity : 65.3 %, PM10 : 0, PM2.5 : 0
[Time : 3002ms] Temperature : 21.8 C, Humidity : 8.8 %, PM10 : 0, PM2.5 : 0
[Time : 2998ms] Temperature : 39.5 C, Humidity : 12.7 %, PM10 : 0, PM2.5 : 0
```

There are some aliases for the `sample()` operator in RxJava. It's `throttleFirst()` and `throttleLast()`.
`throttleFirst` first emits a event and after that it doesn't emit any event during the given time.
![ThrottleFirst](http://kunny.github.io/assets/posts/tip/rx/2016/04/08/rx_cheatsheet_throttle_first/throttle_first.png)

`throttleLast` emits latest event after given period later from the first event occurred. 
![ThrottleFirst](https://camo.githubusercontent.com/95e62a00ba13ce12ab42f6d41431d5afb3b26e76/68747470733a2f2f7261772e6769746875622e636f6d2f77696b692f5265616374697665582f52784a6176612f696d616765732f72782d6f70657261746f72732f7468726f74746c654c6173742e706e67)


#### Buffering events to a list
You can use `buffer()` operator for batching operation of each event.
Moreover, this operator has lots of variants (overloaded versions) so that you can use selectively depends on your needs.

One of the variants looks like below.
```java
prepareLock();

Observable.range(0, 20)
    .concatMap(
        (Function<Integer, ObservableSource<?>>)integer -> Observable.just(integer)
            .delay(400, TimeUnit.MILLISECONDS))
    .buffer(1L, TimeUnit.SECONDS)
    .subscribe(
        list -> System.out.println(attachWithElapsedTime(list.toString())),
        throwable -> releaseLock(),
        this::releaseLock);

waitForLock();
```

In the above code, each number from `range()` operator is emitted per every 400 ms
and the `buffer()` operator collects them per every second.

The result looks like below.

```bash
[Time : 1177ms] [0, 1]
[Time : 998ms] [2, 3]
[Time : 1000ms] [4, 5, 6]
[Time : 1001ms] [7, 8]
[Time : 996ms] [9, 10, 11]
[Time : 1004ms] [12, 13]
[Time : 1001ms] [14, 15, 16]
[Time : 1000ms] [17, 18]
[Time : 85ms] [19]
```

Also you can provide an observable as a parameter of `buffer()` operator to define the time window in which you are interested.
For instance, you can create two or more observables and each of them defines its own time span
and finally you can merge all of them into one observable to use it as a parameter of `buffer()` operator.
It's easy to understand if you imagine a Crontab in the Linux system.
 
Let's take a look at this operator more deeply.
If you want define more complex event window for satisfying your complex specification,
you can use the overriden version of this operator which uses opening and closing selector.

```java
prepareLock();
prepareElapsedTime();

Observable.range(0, 20)
    .concatMap(
        (Function<Integer, ObservableSource<?>>)integer -> Observable.just(integer)
            .delay(200, TimeUnit.MILLISECONDS))
    .doOnNext(val -> System.out.println("onNext : " + val))
    .buffer(
        Observable.interval(1, TimeUnit.SECONDS)
            .doOnNext(val -> System.out.println("opening")),
        (Function<Long, ObservableSource<?>>)aLong -> Observable.interval(500, TimeUnit.MILLISECONDS)
            .doOnNext(val -> System.out.println("closing")))
    .subscribe(
        list -> System.out.println(attachWithElapsedTime(list.toString())),
        throwable -> releaseLock(),
        this::releaseLock);

waitForLock();

```

In the above example, we are providing opening and closing selector to the operator, `buffer()`.
Every items is emitted per every 200 ms, and opening selector emits event per every second.
After that closing selector emits event per every 500 ms.
When you look at the below result, you will notice what I'm describing here.

```bash
onNext : 0
onNext : 1
onNext : 2
onNext : 3
opening
onNext : 4
onNext : 5
onNext : 6
closing
[Time : 1696ms] [4, 5, 6]
onNext : 7
onNext : 8
opening
onNext : 9
onNext : 10
onNext : 11
closing
[Time : 998ms] [9, 10, 11]
onNext : 12
onNext : 13
opening
onNext : 14
onNext : 15
onNext : 16
closing
[Time : 999ms] [14, 15, 16]
onNext : 17
onNext : 18
opening
onNext : 19
closing
[Time : 1000ms] [19]
```

#### Moving window
You should prefer `window()` over `buffer()` if possible because the latter is less predictable in terms of memory usage.
`Window()` operator doesn't emit a list of events but observable for the events.
In other words, it emits stream of stream.

```java
prepareLock();
prepareElapsedTime();

Observable.range(0, 20)
    .concatMap(
        (Function<Integer, ObservableSource<?>>)integer -> Observable.just(integer)
            .delay(200, TimeUnit.MILLISECONDS))
    .window(1L, 3L, TimeUnit.SECONDS)
    .flatMap(value -> value)
    .subscribe(
        list -> System.out.println(attachWithElapsedTime(list.toString())),
        throwable -> releaseLock(),
        this::releaseLock);

waitForLock();
```

In the above example, the window is defined to have 1 second active and followed by 3 second inactive.
The result looks like below.

```bash
[Time : 450ms] 0
[Time : 204ms] 1
[Time : 205ms] 2
[Time : 204ms] 3
[Time : 2240ms] 14
[Time : 205ms] 15
[Time : 205ms] 16
[Time : 207ms] 17
[Time : 205ms] 18
```
In this way, you can avoid unnecessary wrapping that is occurred when you use `buffer()` operator.

#### Skipping Stale Events by Using debounce()
buffer() and window() group several events together so that you can process them in batches.
sample() picks one fairly arbitrary event once in a while. 
These operators do not take into account how much time elapsed between events.

But in the real world, there is a case that we should focus on the elapsed time of each events.
In that case, use use `debounce()` operator.

The most simplest version of this operator is just like below.
```java
prepareLock();

Observable.range(0, 10)
    .concatMap(
        (Function<Integer, ObservableSource<?>>)value -> Observable.just(value)
            .delay(value < 5 ? 200 : 600, TimeUnit.MILLISECONDS))
    .debounce(400, TimeUnit.MILLISECONDS)
    .subscribe(
        list -> System.out.println(list.toString()),
        throwable -> releaseLock(),
        this::releaseLock);

waitForLock();
```

This source stream emits 0 to 9 integer values and first half only has 200 delay to emit next value.
The rest of half of the source stream emits event per every 600 ms.
So the result looks like below.
```bash
4
5
6
7
8
9
```

Of course, you can define your own selector for the `debounce()` operator like below.
```java
prepareLock();

Observable.range(0, 10)
    .concatMap(
        (Function<Integer, ObservableSource<?>>)value -> Observable.just(value)
            .delay(200, TimeUnit.MILLISECONDS))
    .debounce(x -> Observable.empty().delay((Integer)x < 5 ? 400 : 100, TimeUnit.MILLISECONDS))
    .subscribe(
        list -> System.out.println(list.toString()),
        throwable -> releaseLock(),
        this::releaseLock);

waitForLock();
```

The result is like below.

```bash
5
6
7
8
9
```

Finally, there is one more case you have to consider. It's event starvation that is happened 
when the debounce timeout is less than fixed interval of emitted items.
In this case, you may want to set the timeout for the silent moment and for this, you need compose two feature, `defer` and `recursion`.
Let's take a look at below example.

```java
prepareLock();

ConnectableObservable<Long> upstream = Observable.interval(200, TimeUnit.MILLISECONDS)
    .publish();

upstream
    .compose(stream -> timedDebounce(stream, 400, 3000, TimeUnit.MILLISECONDS))
    .take(5)
    .subscribe(
        System.out::println,
        throwable -> releaseLock(),
        this::releaseLock);

upstream.connect();

waitForLock();
```

the `timedDebounce` looks like below.

```java
private <T> Observable<T> timedDebounce(Observable<T> upstream, long timeout, long silentTimeout,
		TimeUnit timeUnit) {
		
Observable<T> onTimeout = upstream.take(1)
    .concatWith(Observable.defer(() -> timedDebounce(upstream, timeout, silentTimeout, timeUnit)));

return upstream
    .debounce(timeout, timeUnit)
    .timeout(silentTimeout, timeUnit, onTimeout);
}
```
At first, for the sake of sharing observable, we use `publish()` operator and then, called `timedDeounce` recursively.
The `timedDebounce` method apply `debounce()` operator to it with a timeout observable
that emits one value and be re-subscribed for the upstream.
In this way, you can implement silent timeout for a debounced stream.


#### Backpressure

Backpressure is a simple protocol that allows the consumer to request how much data it can consume at a time, effectively providing a feedback channel to a producer. 
When the producer has no control over the frequency of data it produces (the source is external or hot), backpressure can not help much.

Backpressure can be implemented like below.

```java
Observable
    .range(1, 10)
    .subscribe(new Subscriber<Integer>() {
    
    @Override
        public void onStart() { 
            request(1);
        }
        
        @Override
        public void onNext(Integer integer) { request(1);
            log.info("Next {}", integer);
        }
        
        //onCompleted, onError...
});
```

This operates exactly the same as its default `range()` operator.
You can hardly see this implementation on the client side and a number of operators implement this as its built-in function.
One example of that is `observaOn()` operator. It has a queue sized 128 and it consumes only 128 event from an upstream for the first time.
After that if it determine that the client can process rest of event, it'll pull more data from the upstream.

If you want to make backpressure supported observable, you should deal with the downstream subscriber inside your observable. (OnSubscribe)

```java
Observable<Integer> myRangeWithBackpressure(int from, int count) { 
    return Observable.create(new OnSubscribeRange(from, count));
}

class OnSubscribeRange implements Observable.OnSubscribe<Integer> {
        //constructor...

    @Override
    public void call(final Subscriber<? super Integer> child) { 
        child.setProducer(new RangeProducer(child, start, end));
    } 
}

class RangeProducer implements Producer {
    @Override
    public void request(long n) {
        //calling onNext() on child subscriber here
    } 
}
```
Like this way, you can create backpressure supported observable.
However, if there is an operator which doesn't support backpressure and you have to use it.
In that case, you can use `onBackpressureBuffer()` operator.

```java
myRange(1, 1_000_000_000) 
    .map(Dish::new)
    .onBackpressureBuffer()
    .observeOn(Schedulers.io())
    .subscribe(x -> {
                System.out.println("Washing: " + x);
                sleepMillis(50);
});
```
In the above code snippet, `onBackpressureBuffer()` operator buffers all of the event from upstream
and serves only the requested amount of data to downstream.
(`onBackpressureBuffer()` operator create infinite buffer internally. So it'll throw MissingBackpressureException when the buffer is full of upstream events.)

Alternatively, you can use `onBackpressureDrop()` operator that drop all of reached events without request from downstream.
(There are some more backpressure complementary operators like `onBackpressureLatest()` but you'd better use backpressure supported operator as possible.)

#### Provide data as much as requested

There are many ways to construct an Observable that supports downstream backpressure requests. 
The easiest solution is to use built-in factory methods like range() or from(Iterable<T>).
So, when you create an observable and the data source you want to pull is fully controllable its emission,
you can wrap it as Iterable<T> and use builtin operator `from(Iterable<T>)` to create observable.
Finally, If you need more flexibility, you can use the factory, called `SyncOnSubscribe`.
It gives us a lot of factory methods for creating backpressure supported observable in the right way.

======
<div class="compat-warn">
!! RxJava 2.0 Compatibility !!
</div>
From RxJava 2.0, if you want to use backpressure supported operator, you have to use **Flowable** 
that is one of newly created observable and fully in charge of that functionallity.
=====