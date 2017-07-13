## Principle
**Imperative programming** 이란 프로그램의 상태를 변경하는 명령들을 직접 사용하는 개발 방법론이다.<br/>
이 용어는 종종 **Declarative programming** 에 대비되는데, 이는 프로그램이 '어떻게 결과를 만들어 내는가?' 보다 '무엇을 이루고자 하는가?'에 초점을 마추는 것이다
**Reactive functional programming** 은 Imperative systems 을 기반으로 추상화된 개념이며, 우리가 비동기적이고 이벤트 지향적인 프로그래밍을 더 쉽게 진행할 수 있도록 돕는다.

푸시를 통한 이벤트 수신을 위해서 옵저버블과 옵저버 쌍이 서브스크립션을 통해 연결된다.
옵저버블은 데이터 스트림을 나타내며 옵저버에 의해 구독될 수 있다.
```java
interface Observable<T> {
    Subscription subscribe(Observer s)
}
```

옵저버는 구독 중에 세가지 타입의 이벤트를 수신 받을 수 있다.

```java
interface Observer<T> {
    void onNext(T t)
    void onError(Throwable t)
    void onCompleted()
}
```
> **onNext()** 메서드를 통한 데이터 수신
 - 0..1..무제한 번 호출 될 수 있다.

> **onError()** 메서드를 통한 오류(Exception 또는 Throwable) 수신
> **onCompleted()** 메서드를 통한 스트림 완료 수신
 - 이 두가지는 종료 이벤트들이다. 이는 이 둘 중 한번의 스트림에서 하나의 이벤트만 발생 할 수 있음을 의미한다.
 이 이벤트가 발생하면, 옵저버블 스트림은 더 이상의 이벤트가 전달되지 않도록 하기 위해 닫힌다.


## Threads
기본적으로, 옵저버블은 여러분이 비동기를 위한 특정한 스케쥴러를 요청하기 전 까지는 동기적인 연속 호출과 같이 동작한다.
```java
Observable.create(s -> {
    s.onNext("First data!");
    s.onNext("Second data!");
    s.onCompleted();
}).subscribe(data -> System.out.println(data));
```

위 예제에서 onNext() 와 onComplete() 메서드는 서브스크라이버(Subscriber)들과 동일한 스레드에서 호출 된다. - 동기
이는 각자의 스레드에서 동작하는 옵저버블들의 합성과 같이 옵저버블과 관계된 다양한 상황들을 위해 의도된 디자인이다. (복잡도 낮춤)

### Synchronous computation
RxJava 는 스트림 데이터를 조작, 병합 전달하기 위해 많은 오퍼레이터 API 를 사용한다
예를들어, `map()`과 `filter()` 그리고 `take()` 같은 오퍼레이터들은 호출 메서드와 동일 스레드에서 호출되고 적용되어진다. - 'onNext()'

```java
Observable<Integer> o = Observable.create(s -> {
    s.onNext(1);
    s.onNext(2);
    s.onNext(3);
    s.onCompleted();
});
o.map(i -> i * 2) /* onNext() 와 동일 스레드 */
 .filter(i -> i < 6) /* onNext() 와 동일 스레드 */
 .subscribe(s -> System.out.println(s));
```

### Asynchronous computation
오퍼레이터들은 어떠한 스레드에서든 실행 될 수 있다. 만약 여러분이 전혀 스케쥴러를 제공하지 않으면, 오퍼레이터들은 서브스크라이버와 동일 스레드에서 수행된다.
그러나, 만약 여러분이 오퍼레이터들을 위해 스케쥴러를 제공하면, 오퍼레이터들은 스케쥴러가 제공하는 스레드에서 스케쥴되고 실행된다.
이 경우에, 여러분의 서브스크라이버들은 마지막 오퍼레이터와 같은 스레드에서 결과를 받게 될 것이다.

결과 값을 받는 스레드를 변경하고 싶을때는, 여러분은 구독(Subscription) 을 위한 특정 스케쥴러 역시 제공할 수 있다.

다음의 예제는 두가지 스케쥴러를 제공하는 경우를 나타낸다.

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
위 코드의 결과는 아래와 같을 것이다.

```bash
[Tid : Thread[RxComputationThreadPool-1,5,main]] doOnNext : 1
[Tid : Thread[RxComputationThreadPool-1,5,main]] doOnNext : 2
[Tid : Thread[RxComputationThreadPool-1,5,main]] doOnNext : 3
[Tid : Thread[RxComputationThreadPool-1,5,main]] doOnNext : 4
[Tid : Thread[RxCachedThreadScheduler-1,5,main]] subscribed : 4
[Tid : Thread[RxCachedThreadScheduler-1,5,main]] subscribed : 8
```

여러분은 아마도 오퍼레이터들과 서브스크라이버들의 스레드 명이 서로 다름을 눈치챘을 것이다.
오퍼레이터들은 ComputationThreadPool 을 사용하는 Computation 스케쥴러에 의해 실행되었고, 서브스크라이버는 CachedThreadScheduler 를 사용하는 IO 스케쥴러로부터 결과를 수신했다.

### Concurrency and Parallelism
개별적인 옵저버블 스트림들은 동시성이나 병렬성에 대해 신경쓰지 않는다.
대신에, 옵저버들은 비동기 옵저버블들을 통해 이것들(동시성, 병렬성)을 달성한다.
동시성이란 어떤 태스크들이 하나의 CPU 코어에서 차례로 수행되는 것을 의미한다. 물론, 태스크는 스케쥴러에 의해 수행시간을 양보하기 위해 멈출 수 있으며, 나머지 로직의 수행을 위해 재개될 수 있다.
한편, 병렬성이란 어떤 태스크들이 그들이 할당된 CPU 코어에서 동시에 실행되는 것을 의미한다.

그러나, 이 부분에서 여러분이 알아야 하는 가장 중요한 것은 옵저버블은 반드시 동시성을 지켜야 한다는 것이다.
다시말해, 옵저버블은 onNext(), onError(), onComplete() 같은 옵저버들의 이벤트들을 차례로 전달하기 위해 반드시 하나의 단일 스트림(스레드)을 가져야 한다.
여기엔 많은 이유가 있지만, 가장 중요한 이유는 옵저버블 스트림에서 동시성을 지키지 않으면 이를 사용하는 우리를 혼란스럽게 하고 적절한 성능을 보장할 수 없기 때문이다.


### Lazy and Eager
기본적으로, 옵저버블은 지연된다. 왜냐하면 옵저버블은 구독(Subscribed) 될 때에만 데이터를 방출하기 때문이다.
이것은 여러분이 여러분이 구독하기 전에 도달하는 데이터를 놓치는 것을 방지해준다. 게다가, 여러분은 이러한 지연성 덕분에 옵저버블은 재사용할 수 있다. (두번 이상 구독 가능)

### Push and Pull
이터러블(Iterable)과 다르게, 옵저버블은 onNext() 메서드로 통지(Push) 한다. (이터러블은 onNext() 메서드를 통해 가져간다(Pull).)
이것은 리액티브 프로그래밍의 매력적인 부분중 하나이다.
만약 여러분이 아래와같이 오퍼레이터들을 연결하면, 서브스크라이버는 필요한 데이터만 수신하고 onComplete() 이벤트 후에는 닫힐 것이다.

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

위 예제에서, numberObservable 는 오직 스트림이 열러있는 동안만 데이터를 방출한다.


### Cardinality
|              |      One             |  Many                   |
|:------------:|:---------------------|:------------------------|
| Synchronous  | T getData()          | Iterable<T> getData()   |
| Asynchronous | Future<T> getData()  | Observable<T> getData() |

옵저버블은 이벤트들의 스트림을 효과적으로 다룰 수 있다. 반면에, 퓨처(Future) 는 그렇지 못하다.
예를들어, 퓨처는 스트림의 끝을 알지 못한다. 왜냐하면 이것은 단일 비동기 결과를 위해서 만들어졌기 때문이다.
같은 이유로, 옵저버블은 `Observable<Order> orders` 로부터 다중 값을 처리할 수 있다.
그러나 퓨처는 `Future<List<Order>> orders` 와 같이 오직 다중 값을 한번에만 받을 수 있다.
옵저버블이 이벤트를 받아서 바로 처리한다는 사실은 사용자 경험에 있어 매우 좋은 부분이다.


### Composition
퓨처를 묶는 것은 옵저버블의 zip() 오퍼레이터로 구현될 수 있다.
이 경우, 묶인 결과는 모든 대상 옵저버블들이 onComplete() 이벤트를 방출해야 수신할 수 있다.
만약, 여러분은 각 대상 옵저버블의 결과가 준비 되자마자 수신하고 싶다면, merge() 나 flatMap() 같은 오퍼레이터를 사용하자.
그것은 여러분이 가능한 빨리 결과를 이용할 수 있도록, 데이터가 준비될 때마다 onNext() 이벤트를 발생시킬 것이다.


### Single
REST API 는 보통 요청과 응답이 1:1 관계를 갖는다. 그래서 때때로 옵저버블의 다양한 상태(Callback)들은 개발자도록 짐이 되기도 한다.
이 경우, 여러분은 하나의 값만을 방출하는 옵저버블의 단순화 버전인 싱글(Single) 을 사용할 수 있다.
여러분은 이 싱글을 여러번 구독하거나 다른 싱글과 합성하거나 심지어 어떤 오퍼레이터들을 적용할 수도 있다. 왜냐하면 싱글이 옵저버블과 정확히 같진 않지만 옵저버블 처럼 행동하기 때문이다.


### Completable
컴플릿터블(Completable) 은 어떠한 onNext() 이벤트도 없이 onComplete() 과 onError() 이벤트만 가지고 있다. (결과 값이 없다)
이것은 여러분이 Database DML - Data Manipulation Language - 같은, 쿼리와 달리 보통 결과 값이 없는 종류의 태스크를 수행할 때 사용될 수 있다.
컴플릿터블에서 주요 관심사항은 태스크가 완료 되었는지 아닌지 이다.
옵저버블에 널(Null) 값은 사용하지 말자. 그것은 RxJava 2.x 버전 때부터 금지되었다. 만약 사용하면 아래와 같은 예외를 던질 것이다.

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

