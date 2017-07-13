### 구조
Observable<T> 는 Iterable<T> 와 여러가지 면에서 비슷하다. 예를 들어 둘은 이벤트 값들이나 스트림 값을 다룬다.
그리고 스트림의 종료를 알려줄 방법을 가지고 있다.
Observable<T> 는 능동적으로 데이터를 방출하는데 반해, Iterable<T> 은 요청에 의해 데이터를 방출한다.

Observable 의 이벤트 이벤트 방출 정의
(* : 0 개 이상의 이벤트 , ? : 대상 이벤트 집합 중 한 개)
OnNext* (OnCompleted | OnError)?

|    정규표현             |    대체제       |     의미                                                             |
|:----------------------|:--------------|:--------------------------------------------------------------------|
| OnNext OnComplete     | Single        | 하나의 값을 방출하고 종료하는 옵저버블                                      |
| OnNext+ OnComplete    | -             | 여러 개의 값을 방출하고 종료하는 옵저버블                                     |
| OnNext+               | -             | 무한정 값을 방출하는 옵저버블                                              |
| OnCompleted | onError | Completion    | 정상 혹은 비정상 종료 결과만 확인하기 위한 옵저버블                              |
| onNext+ onError       | -             | 무한정 값을 방출하는 옵저버블이지만 Timeout 과 같은 상황에 오류가 발생하는 옵저버블    |


### 옵저버블 구독하기
기본적으로 옵저버블은 구독되기 전까지 어떤 이벤트도 방출하지 않는다.
```java
Observable<Integer> randomNumberGenerator = ...

randomNumberGenerator.subscribe(generatedNum -> System.out::println);
```
위 예제는 임의 생성한 정수를 계속해서 구독자에게 전달한다. RX Java 는 그 규약 상 콜백 이벤트 (onNext(), onCompleted(), oError()) 는 단일 스레드에서 호출된다.
옵저버블을 구독하기 위한 subscribe() 는 다양하게 오버로드 되어 있으며 아래와 같다.

```java
// onNext() 를 포함 모든 이벤트를 수신하지 않는다. 예외 발생 시 OnErrorNotImplementedException 예외로 감싸진다.
Disposable subscribe();
// onNext() 를 통한 데이터를 수신한다. 예외 발생 시 OnErrorNotImplementedException 예외로 감싸진다.
Disposable subscribe(Consumer<? super T> onNext);
// onNext() 를 통한 데이터를 수신한다. 예외 발생 시 onError consumer 로 전달한다.
Disposable subscribe(Consumer<? super T> onNext, Consumer<? super Throwable> onError);
// onNext() 를 통한 데이터를 수신한다. 예외 발생 시 onError, 성공 시 onComplete 를 통해 이벤트를 전달한다.
Disposable subscribe(Consumer<? super T> onNext, Consumer<? super Throwable> onError, Action onComplete);
// onNext() 를 통한 데이터를 수신한다. 예외 발생 시 onError, 성공 시 onComplete 를 통해 이벤트를 전달한다. onSubscribe 를 통해서도 Disposable 을 전달한다.
Disposable subscribe(Consumer<? super T> onNext, Consumer<? super Throwable> onError, Action onComplete, Consumer<? super Disposable> onSubscribe);
// Observer 전체 이벤트를 수신한다.
void subscribe(Observer<? super T> observer);
```

### Subscription 과 Subscriber<T> 를 통한 콜백 컨트롤
일반적으로 옵저버블은 하나 이상의 구독자를 갖을 수 있다. 이 때 구독자는 구독 중인 옵저버블의 구독을 취소할 수 있다.
```java
Subscription subscription =
            randomNumberGenerator.subscribe(System.out::println);
//...
subscription.unsubscribe();
```
위 예제를 보면 지금까지 다루지 않았던 Subscription 타입을 볼 수 있다. 옵저버블을 구독하기 위해 subscribe() 메서드를 호출하면 그 결과로 Subscription 을 받게 된다.
Subscription 의 unsubscribe() 메서드를 통해 현재 구독 중인 옵저버블의 구독을 취소할 수 있다.

======
<div class="compat-warn">
!! RxJava 2.0 Compatibility !!
</div>
RxJava 2.0 에서는 Subscription 대신 Disposable 을 돌려 받을 수 있다.

|             | 구독 해제       | 구독 해제 확인       |
|:------------|:--------------|:-----------------|
|Subscription | unsubscribe() | isUnsubscribed() |
|Disposible   | dispose()     | isDisposed()     |
======

옵저버블 구독 중 더 이상 이벤트 수신이 필요하지 않을 경우 unsubscribe() 메서드를 통해 구독 해제하는 것은 메모리 절약 및 불필요한 연산을 방지하는데 도움을 준다.


옵저버블을 해제하는 또 다른 방법은 옵저버블 구독 시 Subscriber 를 사용하여 이벤 트 수신 도중 구독 해제 하는 것이다.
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
RxJava 2.0 에서는 subscriber 대신 DisposableObserver 를 사용할 수 있다.
(Flowable 를 위해서는 DisposableSubscriber 등이 준비되어 있다)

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

### 옵저버블 생성
대부분 RxJava 를 사용하는 동안 우리는 옵저버블을 통해 이벤트를 구독하고, 전달 받은 데이터를 필터링 하거나 가공하는 등의 동작을 수행한다.
외부 API, 예를 들어 Retrofit 과 같은, 를 사용하면 생성 된 옵저버블과의 상호 작용에 초점을 맞추게 되겠지만, 그렇지 않을 경우 우리는 우리의 스트림이나 이벤트를 위한
옵저버블을 생성해야 한다.

| 팩토리 메서드 | 설명 |
|:----|:----|
| Observable.just(value)     | 하나의 값만 방출하고 종료하는 옵저버블 팩토리 메서드               |
| Observable.from(values)    | 하나 이상의 값을 방출하고 종료하는 옵저버블 팩토리 메서드           |
| Observable.range(from, n)  | from 부터 n 개의 정수를 방출하고 종료하는 옵저버블 팩토리 메서드    |
| Observable.empty()         | 값 없이 바로 종료하는 옵저버블 팩토리 메서드                     |
| Observable.never()         | 테스트 용도로 사용되는 아무런 값도 방출하지 않는 옵저버블 팩토리 메서드 |
| Observable.error()         | 에러 이벤트만 방출하는 팩토리 메서드                           |

위에서 언급한 팩토리 메서드들로 옵저버블을 생성해서 구독하면 구독한 스레드와 동일 스레드에서 옵저버블이 동작한다.
물론, 옵저버블을 구독하기 시작한 시점부터 규약에 따른 이벤트를 방출하기 시작한다.
지금까지 이야기한 옵저버블, 즉 구독하면 이벤트를 방출하기 시작하는 옵저버블을 콜드 옵저버블 이라고 한다.
이와 대조적으로 옵저버블 생성 시점부터 구독자와 관계없이 이벤트를 방출하기 시작하고 종료하는 옵저버블을 핫 옵저버블 이라한다.


### 옵저버블 다중 구독
옵저버블은 한번 이상 구독할 수 있다. 이 때, 기본적으로는 구독 할 때 마다 새로운 Subscription 이 생성 된다.
이러한 사실은 이후에 배울 스케쥴러를 적용하면 더욱 명확하게 확인 할 수 있다.
RxJava 에 있어서 스케쥴러를 간략히 설명하자면 옵저버블 체인에서 observeOn(Scheduler), subscribeOn(Scheduler) 메서드를 통해서 옵저버블이 수행 될 스레드와
구독할 스레드를 지정 할 수 있게 해주는 기능이다.

아래와 같이 1~5까지 방출하는 옵저버블을 만들어서 두번 구독하면 스케쥴러 스레드 풀에서 두개의 스레드를 할당 받아 수행된다.
(예제에서는 구독도 별도 스레드에서 하고 있다.)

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

위 예제의 결과는 아래와 같다.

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

위와 같은 상황에서 cache 오퍼레이터를 사용하면 두번 구독한다 하더라도 Subscriber 가 두번 생성되지 않도록 할 수 있다.
cache 는 한번 생성 된 Subscriber 를 재사용한다. 다시 말하자면, 처음 생성 된 Subscriber 에서 발생되는 이벤트들을 캐시해 두었다가
그 이후에 구독하는 Subscriber 에게 처음부터 전달한다. 이러한 이유 때문에 무제한 이벤트를 방출하는 옵저버블에 cache 오퍼레이터를 사용하는 것은 좋은 생각이 아니다.
위 예제에서 주석 처리 된 cache 오퍼레이터 사용부를 주석 해제 하면 아래와 같이 Subscriber 는 한번만 생성되고 이후엔 동일 스레드에서 수행되었음을 확인할 수 있다.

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

### 무제한 이벤트를 방출하는 옵저버블
현실 세계에서 무제한 이벤트를 방출하는 옵저버블이라면 센서 데이터라던가 이벤트 큐 등을 생각해 볼 수 있다.
우리는 아래와 같이 단순하게 무제한 정수를 방출하는 옵저버블을 생성할 수 있다.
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

하지만 위와 같이 while (true) 구문을 사용하는 것은 좋은 선택이 아니다. 구독자가 없어졌음에도 계속 이벤트를 방출할 필요는 없기 때문이다.
이 때 isUnsubscribed(RX 2.0 : isDisposed) 메서드를 통해 구독자가 있는지 확인해 볼 수 있다.
그러므로 아래와 같은 구현이 더 나은 방법이다.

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

이 상태로 infiniteObservable 을 구독하면 당연히 호출 스레드에서 수행되기 때문에 구독 해제 할 방법이 없다.
(물론 Observable 내부에서 스레드를 생성해서 묘사할 수도 있지만, 앞선 예제에서 스케쥴러를 언급했으므로 스케쥴러를 사용해보자)
스케쥴러 적용해서 특정 시점에 unsubscribe 하도록 한 테스트 코드는 아래와 같다.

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

이와 같이 옵저버블에서는 무한정이나 아니냐를 떠나서 isUnsubscribed 를 자주 체크하는 것은 좋은 습관이다.

한편, 무제한 혹은 수행 시간이 긴 옵저버블에 대해 고민해 볼 한가지 사항이 더 있다.
만약 이러한 옵저버블 구독 중에 특정한 상황에 의해서 구독을 취소한다면 그 옵저버블도 바로 취소 될까?
결론은 그렇지 않다. 왜냐하면 우리가 옵저버블에서 늘 onNext() 이벤트 방출 전에 isUnsubscribed 체크를 한다고 해도 이는 데이터가 도착할 때 마다 체크되는 것이지,
구독 해제가 발생하자 마자 해제하는 것이 아니기 때문이다.

이런 경우를 위해 아래와 같이 구독 해제 시 즉각 이벤트를 받아 필요한 리소스 해제 동작을 하도록 만 들 수 있다.
아래와 같이 subscriber 에 구독 해제 신호를 받을 수 있는 Subscription 을 추가해서 필요한 동작을 수행하면 된다.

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
RxJava 2.0 에서는 아래와 같이 Cancellable 을 등록하여 동일 동작을 수행할 수 있다.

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

#### 잘못 설계 된 옵저버블
만약 어떤 옵저버블이 옵저버블 기본 관례를 지키지 않고 그 이벤트를 Concurrent 하게 호출한다고 해 보자.
이 옵저버블의 구현부를 알지 못하고 사용하는 쪽에서는 예상치 못한 결과를 얻을 수 있다.
이 경우에 우리는 serialize() 오퍼레이터를 사용할 수 있다. 해당 옵저버블 구독 시 이 오퍼레이터를 사용하면 이벤트를 직렬화 해줄 뿐 아니라
Terminal event (onError(), onComplete()) 이후에는 onNext() 이벤트가 도착하지 않도록 보장 해 준다.

#### 옵저버블의 예외 전달
옵저버블 안에서 예외가 발생할 경우 시스템의 예외처리 매커니즘에 맡기기 보다는 onError() 이벤트를 통해 하위 스트림으로 예외상황을 전파하는 것이 더 낫다.
이렇게 하기 위해서는 일반적으로 옵저버블 코드 블록 전체를 try-catch 로 감싸는 것이 좋은 방법이다.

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
스케쥴러를 설정하여 실행 스레드를 지정해주지 않아도 자신의 스레드를 가지고 동작하는 오퍼레이터가 있다.
Timer 는 일정 시간 지연 후 Long 값을 방출하도록 할 수 있다.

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

Interval 은 일정 시간 지연 후 일정 시간 간격으로 순차적인 Long 값을 방출하도록 할 수 있다.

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
위 예제는 2초 후부터 1초 간격으로 0부터 시작하는 Long 값이 방출되다가 val 값이 4보다 커지면 구독 취소하고 종료한다.
Interval 은 특정 시간 주기로 서버를 확인하는 폴링이나, 특정 시간 간격으로 화면을 갱신하기 위해 사용될 수 있다.


### Cold 옵저버블과 Hot 옵저버블
Cold 옵저버블은 기본적으로 Lazy 특성을 갖는다. 그래서 누군가 구독하기 전까지는 이벤트를 방출하지 않는다.
일반적으로 Observable.create(), Observable.just() 그리고 Observable.range() 등으로 생성된다.
반면에 Hot 옵저버블은 구독자의 존재 유무와 관계 없이 이벤트를 방출한다. 그렇기 때문에 구독자가 추가되면 구독자는 마치 도청장치(Wiretap)처럼 작동한다.
다시말해 Hot 옵저버블은 구독자와 서로 독립적이다.
위에서 언급했던 Observable.interval() 은 Cold 옵저버블이다. 이것은 구독이 발생하기 전까지 이벤트를 방출하지 않으며,
두개 이상의 구독자가 존재할경우 이들은 서로 독립적으로 이벤트 스트림을 전달 받는다.

어떤 옵저버블을 구독할 때 Cold 와 Hot 옵저버블을 구분하는 것은 중요하다.
왜냐하면 Cold 옵저버블은 우리가 전체 이벤트 세트를 수신 받는 것을 보장하지만, Hot 옵저버블은 구독 이후에 발생하는 이벤트만 수신할 수 있기 때문이다.
이런 Hot 옵저버블의 특성을 변경할 수 있는 방법들이 있지만, 기본적인 특질을 아는 것이 옵저버블의 오용을 방지해 줄 수 있다.

Cold 옵저버블과 Hot 옵저버블을 구분하는 또 다른 특성은 시간 종속성이다.
Cold 옵저버블에서 발생하는 이벤트는 이벤트 세트를 구독자가 구독을 시작하는 시점부터 시작해서 끝까지 전달하므로 시간과 각 이벤트의 종속성은 없다.
반면에 Hot 옵저버블은 보통 특정 시간에 특정 이벤트가 발생하고 이 이벤트는 해당 시점에 구독 중은 구독자들만 전달 받을 수 있으므로 각 이벤트와 시간이 서로 종속적이다.


### 사용예 탐구 (콜백 헬 에서 벗어나기)
우리가 사용자를 위한 애플리케이션을 개발할 때 필연적으로 비동기 요소가 들어갈 수 밖에 없다.
일반적으로 애플리케이션의 메인 스레드는 사용자 UI Event 를 처리하기 위한 스레드로 동작하며, 그 이외의 네트워크나 로컬 파일시스템을 통한 데이터 조회나 조작은
사용자의 사용성을 방해하지 않기 위해 별도의 스레드에서 비동기로 동작한다.
그리고 우리는 보통 이렇게 비동기로 동작한 결과를 사용자에게 보여주고자 하기 때문에 비동기 수행 로직에 콜백을 넣곤 한다.
더욱이 비동기 결과의 조작, 다른 비동기 요청 결과와 병합 등의 로직이 필요하다면 우리는 소위 콜백헬이라 불리는 코드를 접하게 된다.

이러한 복잡한 시나리오에서 우리는 옵저버블을 사용할 수 있다.
이 때, 다음과 같은 사항들을 고려하자.
- 콜백을 주입받는 대신 옵저버블을 반환하자.
 - 옵저버블을 통해 여러번 구독될 수 있다.
 - 옵저버블에서 이용 가능한 오퍼레이터들을 사용할 수 있게 된다.
- 구독 해제 시 불필요한 리소스가 낭비되지 않도록 적절하게 리소스를 해제 하자.
 - onNext() 및 onError() 에서 isUnsubscribe 체크하여 리소스 해제 후 종료.
 - subscriber 에 Subscriptions.create() 를 통해 생성한 객체를 추가 해 구독 해제 이벤트를 바로 수신하여 리소스 해제.
- 기본적으로는 이 상태의 네트워크 자원 액세스 옵저버블은 구독될 때마다 네트워크 연결을 수행할 것이라는 사실을 기억할 것.


### rx.subjects.Subject
Subject 는 옵저버블과 옵저버의 역할을 모두 할 수 있다.
Subject 로 이벤트를 전달할 때는 Subject 의 레퍼런스를 유지하고 있다가 onNext(), onError(), onComplete() 을 호출하면 된다.
Subject 를 외부로 노출할 때는 Observable 로 형변환하여 노출하면 된다.
**Subject 는 onError 전달 시 옵저버 체인을 따라 에러 전달을 하지 않는다 **

PublishSubject : 구독자가 구독을 시작한 이후부터 발생한 이벤트만 전달
PublishSubject 는 생성과 동시에 이벤트를 방출하기 시작하므로 구독자가 구독 시점에 따라 일부 이벤트를 놓칠 수 있다.
이를 방지하기 위해 Observer.create 로 감싸거나 ReplySubject 를 사용할 수 있다.
![PublishSubject](http://reactivex.io/documentation/operators/images/S.PublishSubject.png)

AsyncSubject : 이벤트 소스에서 발생하는 가장 마지막 데이터를 기억했다가 완료 이벤트 발생 시 마지막 데이터 전달 후 완료함
![AsyncSubject](http://reactivex.io/documentation/operators/images/S.AsyncSubject.png)

BehaviorSubject : 새로운 구독자가 등록되면 이벤트 소스에서 발생 한 가장 마지막 데이터부터 전달 시작.
가장 마지막 데이터가 없을 때, 기본 데이터가 설정되어 있다면 기본데이터부터 전달.
![BehaviorSubject](http://reactivex.io/documentation/operators/images/S.BehaviorSubject.png)

ReplaySubject : 새로운 구독자가 등록되면 그동안 발생했던 이벤트를 포함하여 모두 전달함.
확장된 다양한 구현체가 있는데 지정 사이즈가 넘어서면 오래된 데이터를 삭제하거나 혹은 지정된 시간이 경과한 데이터를 삭제하는 등의 메모리 관리형 Subject 들이 그 예이다.

**ReplySubject 를 사용할 때는 onNext 등의 on 시리즈 메서드를 다중 스레드에서 호출하지 않도록 주의 해야 한다.**

**꼭 필요할 경우 subject.toSerialized() 를 이용하여 호출을 직렬화 하자**
![ReplaySubject](http://reactivex.io/documentation/operators/images/S.ReplaySubject.png)


### ConnectedObservable
ConnectedObservable 은 connect() 메서드가 호출되기 전까지 어떠한 이벤트도 방출하지 않는다.
Observable.publish() 를 통해 옵저버블을 ConnectedObservable 로 변형할 수 있다.
ConnectedObservable.refCount() 는 ConnectedObservable 을 일반 옵저버블처럼 변형한다.

**observable.publish().refCount() 를 통해 하나의 스트림을 공유하는 다중 구독을 쉽게 구현할 수 있다.**

**observable.publish().connect() 를 통해 실제 구독 전부터 스트림이 생성되게 할 수 있고, 생성된 스트림도 이후 구독자들간에 공유되게 할 수 있다.**
![ConnectedObservable](https://github.com/ReactiveX/RxJava/wiki/images/rx-operators/publishConnect.png)
