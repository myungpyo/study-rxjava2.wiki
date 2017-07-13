### Operators
An operator is a function that takes upstream Observable<T> and returns downstream Observable<R>, where types T and R might or might not be the same.
Operators can be composed with each other. As a result of that composing, it'll build complex processing graph.

There are variety of pre-defined operators in RxJava.
For instance, Observable.filter() operator extract some interesting items from stream by predicate that can identify whether the data is needed or not.
And Observable.map() operator can enrich or convert each data and pass to downstream.
In addition, there are operators to apply delay for emission starting time or interval of each item.
(e.g. Observable.delay(), Observable.buffer())

Let's take a look at the marble diagram that is important to understand the behavior of an operator.

![MarbleDiagram](http://reactivex.io/documentation/operators/images/mergeDelayError.C.png)
(You can test operator interactively with this web page : [RxMarbles](http://rxmarbles.com))

The square box in the middle of diagram represents operator that is applied to upstream. The name of operator is shown in the box.
And you can find two lines which means upstream observable on top of that square box.

The colored marbles on the line represent each emitted value from the upstream observable. (Different color means different value)

Finally, you can see the line which means downstream subscriber on the bottom of that square box.
And the symbol, "|", means complete event and "X" means error event.


##### Filter operator
Sometimes you want to just a part of events of whole event from upstream.
In this case, you can use filter operator.

![FilterOperator](http://reactivex.io/documentation/operators/images/filter.png)

In this diagram, filter operator is only interested in circular shape. So, the downstream can only receive two events, red and sky blue circular ones.
Of course, you can chain different filters together.
Collapsing consecutive operators into one has pros and cons.
Making a filter as simple as possible is desirable because you can reuse each of them later more easily.
But it also has performance drawbacks and make deeper method call stack.
So, It's up to you how to organize operators, including filter in this case.

```java
Observable<Integer> naturalNumbers = ...;
Observable<Integer> oddNumbers = naturalNumbers.filter(num -> num % 2 != 0);
Observable<Integer> evenNumbers = naturalNumbers.filter(num -> num % 2 == 0);
```

When you create your own filter, you must not modify the source stream even though Collections in java are modifiable.
It is crucial contract in rxjava to make event flow much simpler.


#### Map operator
If you want to perform certain transformation on each event, you can use map operator shown below.

![MapOperator](http://reactivex.io/documentation/operators/images/map.png)

In this diagram, each circular marbles represent each data from upstream.
Then the map operator convert each data which is circular shaped to be diamond shaped.
It means that you can transform the data from upstream to any other types you want.

[TestCase](https://github.com/myungpyo/study-rxjava2/blob/master/app/src/test/java/com/smp/rx2playground/OperatorMapTest.java)

```java
String text = "Hello Developers!";

Observable.fromIterable(Utils.asList(text.toCharArray()))
    .map(value -> value.toString().toUpperCase())
    .reduce((value1, value2) -> value1 + value2)
    .subscribe(System.out::println);

```

In the above example, text is decomposed as characters and then it become an observable that emits each of characters.
After that 'reduce' operator which will take a look later on is used to concat all the characters.

The result of the above code execution is like below.

```bash
HELLO DEVELOPERS!
```

#### doOnNext operator
Sometimes you want to investigate a value at the specific point of observable chain, In this case you can use 'doOnNext' operator.
This operator allows looking at items going through without touching them.
You can inject this operator everywhere on your observable chain.

Watch out !! Do not mutate items of observables. It will be the road to the hell.

#### flatMap operator
FlatMap operator is like a 'map' operator. But it returns wrapped observable that is associated with the other type. (of course, it can be the same type.)

Observable\<T\> + Function from T = Observable\<R\>

![FlatMapOperator](http://reactivex.io/documentation/operators/images/flatMap.c.png)

Let's take an actual example for 'flatMap' operator.

If you have have automatic car checking system.
There are tons of check point in a car including engine, sensors, tires and so on.

This can be implemented by 'map' operator like below.
```java
Observable<Car> cars = ...

Observable<Observable<CheckResult>> checkedResults = cars.map(this::check);

```
In the above example, map operator returns Observable\<CheckResult\> because it can be two or more results depends on the part of car.
(If the part is tire for checking its air pressure, it might be 4, 6 or 8 results for each tire)

At this point, you may be noticed that it wll be hard to deal with this nested observable chain.
You should care about the end of the time for each checking step Because it has different time consuming for each other.

Ta da!! In this case, you can use 'flatMap' Operator.
 
```java
Observable<Car> cars = ...

Observable<CheckResult> checkedResults = cars.flatMap(this::check);

```
the 'flatMap' operator flatten observables to single stream of observable.
So, you don't have to worry about the each part of total checking list.
If you want, you just filter malformed part and report them to subscriber. :)

In some cases, you may have to use 'Iterable' for observable source.
For example,
```java
Observable<Car> cars = ...
Observable<CheckResult> checkedResults = cars
    .flatMap(car -> Observable.from(car.getCheckPoints()));
```
In other phrase using 'map' operator is shown below.
```java
Observable<Car> cars = ...
Observable<CheckResult> checkedResults = cars
    .map(Car::getCheckPoints))
    .flatMap(Observable::from);
```

Observable creation from iterable can be simplified by 'flatMapIterable'
```java
Observable<Car> cars = ...
Observable<CheckResult> checkedResults = cars
    .flatMapIterable(Car::getCheckPoints));
```

At this point, there is one more considerable thing.
If getCheckPoints() method has heavy logic in it, it had better get observable from the method for lazy execution.

You can use overloaded versions of flatMap operator for some reasons.
One of them is like below,
```java
public final <R> Observable<R> flatMap(
    Function<? super T, ? extends ObservableSource<? extends R>> onNextMapper,
    Function<? super Throwable, ? extends ObservableSource<? extends R>> onErrorMapper,
    Callable<? extends ObservableSource<? extends R>> onCompleteSupplier)

```

[TestCase](https://github.com/myungpyo/study-rxjava2/blob/master/app/src/test/java/com/smp/rx2playground/OperatorFlatMapTest.java)


!!! Need to know about onErrorMapper !!!

#### Postpone event emission
You can emit items with a delay.
timer() operator emits long value - specifically 0 - after a delay time you specified.
It means you can have some initial delay for an observable.
But you can't set the delay time for each emitted item.
If you want to do that, use delay() operator that is more comprehensive than timer().

[TestCase](https://github.com/myungpyo/study-rxjava2/blob/master/app/src/test/java/com/smp/rx2playground/OperatorDelayTest.java)

Example for timer() operator
```java
prepareLock();

Observable
    .timer(2, TimeUnit.SECONDS)
    .flatMap(i -> Observable.just("a", "bc", "def"))
    .subscribe(new DisposableObserver<String>() {
        @Override
        public void onNext(String value) {
            System.out.println(attachWithTid(value));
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

Example for delay() operator

```java
prepareLock();

Observable
    .just("a", "bc", "def")
    .delay(word -> Observable.timer(word.length(), TimeUnit.SECONDS))
//  .flatMap(word -> Observable.timer(word.length(), TimeUnit.SECONDS).map(x -> word))
    .subscribe(new DisposableObserver<String>() {
        @Override
        public void onNext(String value) {
            System.out.println(attachWithTid(value));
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

We, also, use lock in this example because both of timer() and delay() operators use its own scheduler.
The result is like below. Look at the thread name of each line on the result.
(Both of them use ComputationScheduler for its execution.)

You can also implement the same thing with flatMap() and timer() operators.
Uncomment the line that uses flatMap() operator and comment out the line that uses delay() operator.
(delay() operator uses flatMap() operator internally.)

As you already may know, flatMap() operator does not guarantee about what order of emitted items.
This is because flatMap generate separated downstream from upstream.

Let's look at the below example.

```java
prepareLock();

String[] sentences = new String[] {
    "This is my first experience",
    "Thank you for your kindness",
    "Android is one of the most famous platform for mobile development."
};

Observable.fromArray(sentences)
    .flatMap(sentence -> splitWithDelay(sentence, 1000))
    .subscribe(new Observer<String>() {
        @Override
        public void onSubscribe(Disposable d) {

        }

        @Override
        public void onNext(String s) {
            System.out.println(s);
        }

        @Override
        public void onError(Throwable e) {
            System.out.println("onError : " + e.getMessage());
            releaseLock();
        }

        @Override
        public void onComplete() {
            System.out.println("onComplete");
            releaseLock();
        }
    });

waitForLock();

```

And splitWithDelay method looks like below. (Don't care about that I start a thread inside a observable. This is intended for testing.)

```java
private Observable<String> splitWithDelay(String text, long delayInMills) {
    return Observable.create(e -> {
        // This is bad way but for testing.
        new Thread() {
            @Override
            public void run() {
                try {
                    String[] tokens = text.split(" ");

                    int index = 0;
                    for (String token : tokens) {

                        Thread.sleep(delayInMills);

                        e.onNext(token);
                        index++;
                    }
                } catch (Throwable t) {
                    e.onError(t);
                    return;
                }
                e.onComplete();
            }
        }.start();
    });
}

```

The result looks like below.

```bash
Thank
This
Android
you
is
is
for
one
my
your
first
of
kindness
the
experience
most
famous
platform
for
mobile
development.
onComplete

```

Sliced tokens are appeared randomly. Because there are 3 downstream which is generated from upstream.
And each downstreams, of course, are independent each other.
 
But if you want to keep the order of the upstream, you can use concatMap().
It will operate just like the way you want.

Substitute flatMap() operator to concatMap() on the above example.
Then, the result would look like below.

```bash
This
is
my
first
experience
Thank
you
for
your
kindness
Android
is
one
of
the
most
famous
platform
for
mobile
development.
onComplete
```

As you may expected, It's ordered.

Notice!!

If you have a tons of url to load and you decide to use flatMap() operator for this task,
be careful. flatMap() operator just generate downstream per onNext() event of upstream.
This can cause DOS attach to the target server or client may be in trouble using network resources like socket.

In this case, you can use 'maxConcurrent' parameter of flatMap().
See below example.
```java
prepareLock();

String[] articleUrls = new String[] {
    "http://www.it-news.com/article/100",
    "http://www.it-news.com/article/101",
    "http://www.it-news.com/article/102",
    "http://www.it-news.com/article/103",
    "http://www.it-news.com/article/104",
    "http://www.it-news.com/article/105",
    "http://www.it-news.com/article/106",
    "http://www.it-news.com/article/107",
    "http://www.it-news.com/article/108",
    "http://www.it-news.com/article/109",
};

Observable.fromArray(articleUrls)
    .flatMap(this::mockHttpCall, 3)
    .subscribe(System.out::println, e -> releaseLock(), this::releaseLock);

waitForLock();

```

And mockHttpCall method looks like below.

```java
private Observable<String> mockHttpCall(String url) {
    return Observable.create(e -> {
        // This is bad way but for testing.
        new Thread() {
            @Override
            public void run() {
                try {
                    Thread.sleep(3000);
                    e.onNext(url.toUpperCase());
                } catch (Throwable t) {
                    e.onError(t);
                    return;
                }
                e.onComplete();
            }
        }.start();
    });
}

```

In above example, I set 3 as a maxConcurrent parameter of flatMap().
So, the result is like below.
```bash
HTTP://WWW.IT-NEWS.COM/ARTICLE/102
HTTP://WWW.IT-NEWS.COM/ARTICLE/101
HTTP://WWW.IT-NEWS.COM/ARTICLE/100
(After a few seconds)
HTTP://WWW.IT-NEWS.COM/ARTICLE/105
HTTP://WWW.IT-NEWS.COM/ARTICLE/103
HTTP://WWW.IT-NEWS.COM/ARTICLE/104
(After a few seconds)
HTTP://WWW.IT-NEWS.COM/ARTICLE/106
HTTP://WWW.IT-NEWS.COM/ARTICLE/107
HTTP://WWW.IT-NEWS.COM/ARTICLE/109
(After a few seconds)
HTTP://WWW.IT-NEWS.COM/ARTICLE/108
```

Of course, you can control the max concurrent level using scheduler that has max worker size.
 

#### merge() operator
When you have 2 or more observable that has the same response type and you want to subscribe them at once,
you can use merge() operator.

![mergeOperator](http://reactivex.io/documentation/operators/images/merge.png)

Merge operator merge two or more upstream and emit event to downstream as they occurred.
When an error is occurred on a stream, it stops and closes all of the merged stream.

But, In this circumstance, what can you do if you want to get all of the onNext() event even though there were errors on some upstreams?

You can use mergeDelayError() operator then.

![mergeDelayOperator](http://reactivex.io/documentation/operators/images/mergeDelayError.C.png)

As you see, mergeDelayError() operator keeps going its emission even though there were errors.

By the way, you can also use mergeWith() operator when you have only 2 observables to merge.

#### zip() and zipWith()
Ziping is combining two or more upstreams into one downstream.
To be more specific, it compose emitted item from each stream sequentially.

![zipperator](http://reactivex.io/documentation/operators/images/zip.png)

You can think robot factory as an example.
```bash
Stream 1 - make head of robot (H)
Stream 2 - make chest of robot (C)
Stream 3 - make arms of robot (A)
Stream 4 - make legs of robot (L)

ziping all of above 4 streams and emitting to downstream.

onNext(H1-C1-A1-L1), onNext(H2-C2-A2-L2), ... 
```

Also, you can use zipWith() operator when you only have 2 observables to zip.
Zip operation would be stopped when one or more upstream generate terminal event (complete or error).
In other words, Zip can be finished without any result.


#### Combining not synchronized streams with one another
When there are two upstreams that one emits its item very fast and another one emits slowly.
Then fact observable have to wait until next item is emitted from slower one.

For this reason, RxJava has many variations for composing upstreams.
In this case, you can use combineLatest() operator. It is looks like below.

![combineLatestOperator](http://reactivex.io/documentation/operators/images/combineLatest.png)

[TestCase](https://github.com/myungpyo/study-rxjava2/blob/master/app/src/test/java/com/smp/rx2playground/OperatorCombineLatestTest.java)

Below is an example of combineLatest operator.

```java
prepareLock();

Observable.combineLatest(
    Observable.interval(1, 1, TimeUnit.SECONDS).map(x -> "A" + x).take(6),
    Observable.interval(1, 2, TimeUnit.SECONDS).map(x -> "B" + x).take(6),
    (a, b) -> a + ":" + b
).subscribe(System.out::println, e -> releaseLock(), this::releaseLock);

waitForLock();
```

the first observable source generate A(Sec) by a second.
And the second one generate B(Sec) by two seconds.

The result looks like below.
```bash
A0:B0
A1:B0
A2:B0
A2:B1
A3:B1
A4:B1
A4:B2
A5:B2
A5:B3
A5:B4
A5:B5
```

if you change the value of take() operator of first observable source to 1
(like `Observable.interval(1, 1, TimeUnit.SECONDS).map(x -> "A" + x).take(1)`)
then the result looks like below
```bash
A0:B0
A0:B1
A0:B2
A0:B3
A0:B4
A0:B5
```
Did you notice? Although the first observable is finished, combined emission is not stopped until all of the observable sources are done.
Active observables just use latest value from finished observables.

##### withLatestFrom operator
If you want to subscribe from an observable and ,at that time, also you want compose the event with other latest upstream's event,
then use withLatestFrom() operator.

the withLatestFrom() operator looks like below.

![combineLatestOperator](http://reactivex.io/documentation/operators/images/withLatestFrom.png)

You can see the downstream that only receives event when the observable for circular event emits a event.

##### startWith operator
If you want to avoid initial delay or set a initial event, you can use startWith operator.

```java
Observable.just(1, 2, 3)
    .startWith(0)
    .subscribe(System.out::println);
```

Result
```bash
0
1
2
3
```

It simply emits the initial value which is offered by startWith operator when it is subscribed.
Easy huh? :)

#### amb operator
amb stands for ambiguous.
If you don't care about which source observable emits and you just care about the fast responsiveness,
you can use this operator.
This operator listens to all the provided upstreams. And when an upstream emits event, amb discard all the other streams.
As a result, you will subscribe from the fastest observable among all the observables.

the mable diagram is here.
![ambOperator](http://reactivex.io/documentation/operators/images/amb.png)

