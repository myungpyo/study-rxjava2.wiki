### Operators
Operator 는 upstream Observable<T> 에 적용되어 Observable<R> 을 만들어내는 것이며, T 와 R (각 옵저버블의 타입) 은 같을 수도 있고, 다를 수도 있다.
Operator 들은 서로 체이닝되어 동작할 수 있으며, 이는 결국 복잡한 연산 그래프를 만들어 낸다.

RxJava 에는 다양한 미리 정의 된 Operator 들이 존재한다.
예를 들어, Observable.filter() 오퍼레이터는 판별자(Predicate) 에 의해서 관심있는 항목들만 스트림으로부터 뽑아낸다. 이 판별자는 해당 데이터가 필요한지 아닌지를 판단하는 로직이 들어있다.
그리고 Observable.map() 오퍼레이터는 각 데이터를 가공, 보충하여 다운스트림으로 보낼 수 있다.
또한, 업스트림에서 데이터가 방출되는 최초 딜레이나, 데이터 간 딜레이를 조정할 수 있는 오퍼레이터 들도 있다.
(참고 : Observable.delay(), Observable.buffer())

오퍼레이터의 동작을 이해하기 위해 중요한 마블 다이어그램을 살펴보자.

![MarbleDiagram](http://reactivex.io/documentation/operators/images/mergeDelayError.C.png)
(직접 움직여가며 다이나믹하게 오퍼레이터를 테스트 해보고 싶다면 이 사이트를 이용하자 : [RxMarbles](http://rxmarbles.com))

다이어그램의 가운데 있는 사각형은 업스트림에 적용되는 오퍼레이터를 나타낸다. 오퍼레이터의 이름은 사각형 안에 표기되어 있다.
그리고 사각형 박스 위에는 두개의 실선이 있는데, 이는 업스트림 옵저버블 두개를 나타낸다.

실선 위에 채색된 마블은 업스트림에서 방출되는 각각의 데이터를 의미한다. (서로 다른 색상은 서로 다른 값을 의미한다.)

마지막으로, 사각형 아래 위치한 실선은 다운스트림 구독자를 의미한다.
그리고 "|' 표시는 이벤트의 종료를 "X" 표시는 에러로 인한 종료를 의미한다. 


##### Filter operator
때떄로 우리는 업스트림에서 발생하는 이벤트 중 일부만 수신하고자 하는 경우가 있다.
이 경우 우리는 filter() 오퍼레이터를 사용할 수 있다.

![FilterOperator](http://reactivex.io/documentation/operators/images/filter.png)

위 다이어그램에서 filter() 오퍼레이터는 원 모양에만 관심이 있다. 그래서 다운스트림은 빨간색과 하늘색 두가지 둥근 이벤트만 수신할 수 있다.
물론, 우리는 서로 다른 필터들을 체이닝하여 중첩 적용할 수 있다.
이 때, 연속되는 필터를 물론 하나의 필터로 만들어 적용할 수도 있지만, 이렇게 하는 것에는 장단점이 존재한다.
필터를 가능한 단순하게 디자인하는 것이 바람직한 방식인데 그 이유는 우리가 나중에 그 각각의 필터를 쉽게 재사용 할 수 있기 때문이다.
하지만 이런 바람직한 디자인은 성능 저하를 수반하며 깊은 메서드 호출 스택을 남긴다.
그러므로 이 경우와 같은 filter() 오퍼레이터의 사용을 포함하여 오퍼레이터를 사용할 때 어떠한 방식으로 사용할지는 여러분의 판단에 달렸다.


```java
Observable<Integer> naturalNumbers = ...;
Observable<Integer> oddNumbers = naturalNumbers.filter(num -> num % 2 != 0);
Observable<Integer> evenNumbers = naturalNumbers.filter(num -> num % 2 == 0);
```

만약 우리가 직접 필터를 만든다면 우리는 반드시 업스트림의 데이터를 변경해서는 안된다. (Java Collection 이 변경 가능한 컨테이너라도)
이것은 RxJava 에서 이벤트 흐름을 보다 단순하게 하기 위한 중요한 규칙이다.


#### Map operator
만약 우리가 각각의 이벤트에 대해서 특정 변환을 수행하고 싶다면, 우리는 아래와 같은 map() 오퍼레이터를 사용할 수 있다.

![MapOperator](http://reactivex.io/documentation/operators/images/map.png)

이 다이어그램에서, 각각의 둥근 마블은 업스트림으로부터 방출되는 각각의 데이터를 의미한다.
그러면 map() 오퍼레이터는 둥근 모양인 각각의 데이터를 다이아몬드 모양의 데이터로 변환한다.
이것은 우리가 업스트림에서 전달되는 데이터를 어떠한 형태/타입으로건 변경할 수 있음을 의미한다.

[TestCase](https://github.com/myungpyo/study-rxjava2/blob/master/app/src/test/java/com/smp/rx2playground/OperatorMapTest.java)

```java
String text = "Hello Developers!";

Observable.fromIterable(Utils.asList(text.toCharArray()))
    .map(value -> value.toString().toUpperCase())
    .reduce((value1, value2) -> value1 + value2)
    .subscribe(System.out::println);

```

위 예제에서, 문자열은 문자 단위로 분리되고, 이 문자를 각각 방출하는 옵저버블이 된다.
그 후에 나중에 살펴볼 reduce() 오퍼레이터가 각각의 문자들을 연결하기 위해 사용된다.

위 코드의 실행 결과는 아래와 같다.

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

