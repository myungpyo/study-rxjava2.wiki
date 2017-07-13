### Advanced Operators
이제 몇몇 더 복잡하고 다양한 기능을 제공하는 오퍼레이터들에 대해서 이야기 해보자.

### Operators per-stream basis.
#### Scan() operator
Scan() 오퍼레이터는 스트림의 이벤트들을 축적하며 지속적으로 방출한다. (A, A+B, A+B+C)

[TestCase](https://github.com/myungpyo/study-rxjava2/blob/master/app/src/test/java/com/smp/rx2playground/OperatorScanTest.java)

![ScanOperator](http://reactivex.io/documentation/operators/images/scan.png)

scan 오퍼레이터 예제
```java
Observable.range(1, 10)
    .scan((val1, val2) -> val1 + val2)
    .subscribe(System.out::println);
```

#### Reduce() operator
Reduce() 오퍼레이터는 Scan() 오퍼레이터와 유사하다. 다만, Reduce() 오퍼레이터는 축적되고 있는 중간 이벤트는 방출하지 않고 최종 결과 이벤트만 방출한다.

[TestCase](https://github.com/myungpyo/study-rxjava2/blob/master/app/src/test/java/com/smp/rx2playground/OperatorReduceTest.java)

![ReduceOperator](http://reactivex.io/documentation/operators/images/reduce.png)

reduce 오퍼레이터 예제
```java
Observable.range(1, 10)
    .reduce((val1, val2) -> val1 + val2)
    .subscribe(System.out::println);
```

Reduce() 오퍼레이터는 map() 오퍼레이터와 takList() 오퍼레이터의 조합으로 구현될 수 있다.
```java
public <R> Observable<R> reduce(
    R initialValue,
    Func2<R, T, R> accumulator) {
    return scan(initialValue, accumulator).takeLast(1);
}

```
만약 무한 스트림에 scan() 과 reduce() 오퍼레이터를 사용하면 이 둘은 서로 다르게 동작할 것임을 알고 있어야 한다.
scan() 오퍼레이터는 업스트림으로부터 언제든 이벤트가 발생하면 바로 다운스트림으로 전달하기 때문에 지속적으로 값을 전달 할 수 있지만,
reduce() 오퍼레이터는 종료 이벤트를 받기 전까지 어떠한 값도 방출하지 않기 때문에 영원히 값을 전달하지 못한다.

#### collect() operator
만약 업스트림으로부터의 값들을 단순히 변경 가능한 컨테이너에(ex. Collection) 모으고자 할 때는 collect() 오퍼레이터를 사용할 수 있다.

[TestCase](https://github.com/myungpyo/study-rxjava2/blob/master/app/src/test/java/com/smp/rx2playground/OperatorCollectTest.java)

![ReduceOperator](http://reactivex.io/documentation/operators/images/collect.png)

collect 오퍼레이터 예제
```java
Observable.range(1, 10)
    .collect(ArrayList::new, List::add)
    .map(Utils::collectionToString)
    .subscribe(System.out::println);

```

위 예제에서 사용한 collectionToString 메서드는 아래와 같이 생겼다. 
```java
public static String collectionToString(Collection collection) {

    StringBuilder sb = new StringBuilder();
    sb.append("[");

    Iterator iterator = collection.iterator();
    for (;iterator.hasNext();) {
        sb.append(iterator.next());
        if (iterator.hasNext()) {
            sb.append(",");
        }
    }

    sb.append("]");
    return sb.toString();
}

```

#### single() operator
만약 우리가 업스트림으로부터 정확히 하나의 값만 전달될 것을 안다면 (ex. REST API), 우린 single() 오퍼레이터를 사용할 수 있다.
이 오퍼레이터는 종료이벤트가 도착하기 전에 두번째 이상의 값이 도착하면 예외를 발생시킨다.

[TestCase](https://github.com/myungpyo/study-rxjava2/blob/master/app/src/test/java/com/smp/rx2playground/OperatorSingleTest.java)

```java
Observable.range(1, 10)
    .single(0)
    .subscribe(System.out::println, System.out::println);
```
위 코드는 아래와 같은 예외를 발생시킨다.
```bash
java.lang.IllegalArgumentException: Sequence contains more than one element!
```

#### distinct() operator
업스트림에서 새로운 값이 방출될 때마다, distinct() 오퍼레이터는 내부적으로 한번도 발생하지 않았던 이벤트인지 확인한다.
다시말해, 우린 이 오퍼레이터를 통해서 업스트림으로부터 발생하는 값 중 중복 값을 제거할 수 있다.

[TestCase](https://github.com/myungpyo/study-rxjava2/blob/master/app/src/test/java/com/smp/rx2playground/OperatorDistinctTest.java)

![DistinctOperator](http://reactivex.io/documentation/operators/images/distinct.png)

```java
String[] students = {"Robert", "Mark", "Tim", "Jenifer", "Lucas", "Mark", "Jenifer"};

Observable.fromArray(students)
    .distinct()
    .subscribe(System.out::println, System.out::println);

```

위 예제의 결과는 아래와 같다. 

```bash
Robert
Mark
Tim
Jenifer
Lucas
```

#### distinctUntilChanged() operator
만약 업스트림에서 지속적으로 발생하는 이벤트 중 직전 이벤트와 같은 경우는 수신하고 싶지 않다면 distinctUntilChanged() 오퍼레이터를 사용할 수 있다.

![DistinctUntilChangedOperator](http://reactivex.io/documentation/operators/images/distinctUntilChanged.key.png)

이 오퍼레이터를 이용하여 우리는 이벤트가 변경 된 경우에만 수신할 수 있다
이 오퍼레이터의 실용적인 예제로는 화면에 보여주는 상태값을 예로 들 수 있다.
상태가 화면에 표시된 이후로 변경되지 않았을 때는 중복된 이벤트에 대해서 궅이 화면에 다시 그릴 이유가 없다.
이 경우에 우린 효율성을 위해 이 오퍼레이터를 사용할 수 있다.

### Slicing and Dicing
`take(n)` 오퍼레이터는 업스트림으로에서 처음부터 n 만큼의 이벤트를 수신한 수 조기에 구독 해제 함으로써 업스트림을 닫아버린다. 

`skip(n)` 은 정확히 `take(n)` 오퍼레이터의 반대로 동작한다. `skip(n)` 은 업스트림에서 전달되는 값 중 처음부터 n 개의 값을 무시한 후 이후 전달 되는 값들을 수신한다.
이 경우에, n 에 음수값이 오면 0 으로 간주되고 업스트림에서 방출하는 값보다 큰 값이 오면 그저 업스트림의 최대 이벤트 개수로 간주된다. 

그리고 이런 종류의 오퍼레이터들이 RxJava 에는 수도 없이 많이 있다. 
아래는 일부 이러한 성향의 오퍼레이터들을 나열해 보았다.
`takeLast(n)`, `skipLast(n)`, `first()`, `last()`, `takeFirst(predicate)`, `takeUntil(predicate)`, `takeWhile(predicate)`, `elementAt(n)`, `...OrDefault()`
`count()`, `all(predicate)`, `exists(predicate)`, `contains(value)`

 ### Combining streams
 concat() 오퍼레이터 (그리고 인스턴스 오퍼레이터인 concatWith() 역시) 는 두개 이상의 옵저버블을 연결한다.
 만약 두개의 옵저버블이 연결되면 나중에 연결된 옵저버블은 앞선 옵저버블이 종료된 후 구독을 시작하게 된다.
 옵저버블 기본 명세에 의해서 하나의 리스트에서 앞쪽 항목들과 뒤쪽항목들을 연결할 수 있다.
 아래 예제를 보자.
 

 [TestCase](https://github.com/myungpyo/study-rxjava2/blob/master/app/src/test/java/com/smp/rx2playground/OperatorConcatTest.java)

 ```java
 Observable<Integer> numbers = Observable.range(1, 10);

Observable.concat(
    numbers.take(3),
    numbers.takeLast(3)
 ).subscribe(System.out::println);
 ```

 결과는 아래와 같다.

 ```bash
 1
 2
 3
 8
 9
 10
 ```

#### Comparison of concat(), merge() and switchOnNext() operator
아마 이미 알고있겠지만, concat() 은 업스트림 옵저버블의 순서를 유지한다.
반면에 merge() 는 빠르게 업스트림의 이벤트를 수신하여 다운스트림으로 바로 전달한다.
이것은 이해하기 쉬운 편이지만, 한가지 더 알고 넘어가야 할 오퍼레이터가 있다.
그것은 바로 switchOnNext() 오퍼레이터!!

(-- 한글 버전에서만 든 예제)
음... 궅이 케이스를 생각해보자면 저, 중, 고수준의 이미지 프로세서가 있고 그것의 수행시간 역시 당연히 언급한 순서대로라고 해보자.
이 프로세서들은 이미지가 표시될 뷰를 48 조각으로 나누어 onNext(Bitmap partOfImage) 형식으로 지속적으로 전달한다고 생각해보자.
이 경우 우리는 저수준 이미지 프로세서로부터 생성된 이미지를 순차적으로 화면에 보이다가, 중수준이 완료되면 처음 부분부터 다시 렌더링하기 시작하고
마지막으로 고수준이 완성되면 다시 처음부터 화면에 렌더링하여 사용자에게 더 선명한 이미지를 점증적으로 보여줄 수 있다.

이런 내용은 아래와 같은 마블 다이어그램으로 설명 될 수 있다.

![SwitchOnNext](http://reactivex.io/documentation/operators/images/switchDo.png)


#### groupBy() operator
간혹 우리는 업스트림에서 발생하는 이벤트들을 그룹핑하여 수신하고자 하는 경우가 있다.
아마도 그룹 타입 다른 오퍼레이션을 적용한다거나 하는 등의 이유일 것이다.
이 경우, 우리는 groupBy() 오퍼레이터를 사용할 수 있다.

![GroupBy](http://reactivex.io/documentation/operators/images/groupBy.c.png)

보는 바와 같이, groupBy() 오퍼레이터는 업스트림 이벤트를 그룹핑하여 같은 한 그룹에서는 같은 그룹에 속하는 이벤트들만 방출 되도록 할 수 있다.


다음은 이해를 돕기위한 테스트 케이스 이다.

[TestCase](https://github.com/myungpyo/study-rxjava2/blob/master/app/src/test/java/com/smp/rx2playground/OperatorGroupByTest.java)

```java
// PRE-DEFINED CLASSES AND METHODS FOR TESTING

String getFactoryName(GroupedObservable<Class, Robot> group) {
    return group.getKey().getSimpleName() + " Factory";
}

interface Robot {
    String move();
    String work();
}

class PackagedRobot implements Robot {
    private String factory;
    private Robot robot;

    public PackagedRobot(String factory, Robot robot) {
        this.factory = factory;
        this.robot = robot;
    }

    @Override
    public String move() {
        return "Made in " + factory + " : " + robot.move();
    }

    @Override
    public String work() {
        return "Made in " + factory + " : " + robot.work();
    }
}

private static class LaborRobot implements Robot {

    @Override
    public String move() {
        return "Move!! What a busy day!!";
    }

    @Override
    public String work() {
        return "Z~~~~i~~~ing";
    }
}

private static class WarRobot implements Robot {

    @Override
    public String move() {
        return "Move Move!!";
    }

    @Override
    public String work() {
        return "Boom ~~~~!!!";
    }
}

private static class HarvestRobot implements Robot {

    @Override
    public String move() {
        return "Move!! Let's get through!!";
    }

    @Override
    public String work() {
        return "Ti ki Ti ki ~~";
    }
}

```

```java
//Test case

Robot[] robots = {
    new LaborRobot(),
    new WarRobot(),
    new HarvestRobot(),
    new HarvestRobot(),
    new LaborRobot(),
    new WarRobot(),
    new LaborRobot()
};

Observable.fromArray(robots)
    .groupBy((Function<Robot, Class>)Robot::getClass)
    .doOnNext(group -> {System.out.println("Factory has been built : " + getFactoryName(group));})
    .flatMap(group -> group.map(o -> new PackagedRobot(getFactoryName(group) , o)))
    .map(PackagedRobot::move)
    .subscribe(System.out::println);

```

결과는 아래와 같다.
```bash
Factory has been built : LaborRobot Factory
Made in LaborRobot Factory : Move!! What a busy day!!
Factory has been built : WarRobot Factory
Made in WarRobot Factory : Move Move!!
Factory has been built : HarvestRobot Factory
Made in HarvestRobot Factory : Move!! Let's get through!!
Made in HarvestRobot Factory : Move!! Let's get through!!
Made in LaborRobot Factory : Move!! What a busy day!!
Made in WarRobot Factory : Move Move!!
Made in LaborRobot Factory : Move!! What a busy day!!
```

여기엔 3가지 종류의 로봇이 있다. : 노동자, 전쟁용, 농부
이것들은 Robot 이라는 클래스로 추상화 되어 있다.

먼저, 특정 타입의 로봇들을 항목으로 갖는 배열로부터 옵저버블을 생성한다.

그리고 각 그룹 스트림을 수신하기 위해 groupBy() 오퍼레이터를 적용한다.

그 후, 각 스트림을 컨커런트하게 수신하기 위해 flatMap() 오퍼레이터를 적용한다.

마지막으로 각 로봇의 move() 메서드를 호출함으로써 각 로봇을 string 객체로 전환한다.

결과를 보면 각 로봇은 그 타입에 따라 동일한 Factory(Stream 을 의미)에서 생성되어 move() 메서드를 정확하게 호출하고 있음을 알 수 있다.


### Reusing operator using compose()
우리가 특정 오퍼레이터 세트를 자주 사용한다면, 우리는 이 오퍼레이터를 한번에 적용하기 위한 메서드를 만들고 싶을 수 있다.
하지만 이러한 방식은 오퍼레이터 체인을 끊어버리고 만다. Java 언어를 사용하는 개발자로써 이 문제를 해결하는 것은 꽤나 버거운 일일 수 있다.
왜냐하면 Java 는 타입에 익스텐션을 추가하는 것을 허용하지 않기 때문이다.

이 경우, 우리는 compose() 오퍼레이터를 사용할 수 있다. 이 오퍼레이터는 Observable<T> 를 구독하여 Observable<R> 을 방출한다.
물론 T 와 R 은 같은 타입일 수 있다. 수신과 방출 과정 사이에서 우리는 업스트림 옵저버블에 다양한 오퍼레이터들을 적용할 수 있다.

다음은 문자 배열로부터 정수를 추출하는 예제이다.

[TestCase](https://github.com/myungpyo/study-rxjava2/blob/master/app/src/test/java/com/smp/rx2playground/OperatorComposeTest.java)

```java
@Test
public void testConcatOperator() {

    String[] numberOrChar = {"1", "2", "A", "B", "C", "D", "3", "4", "E", "5"};

    Observable.fromArray(numberOrChar)
        .compose(this::integerOnly)
        .subscribe(System.out::println);

}

private <T> ObservableSource<Integer> integerOnly(Observable<T> upstream) {

    return upstream.filter(t -> {
        if (t instanceof Integer) {
            return true;
        }

        if (t instanceof String) {
            try {
                Integer.parseInt((String)t);
                return true;
            } catch (Throwable throwable) {
                return false;
            }
        }

        return false;
    }).map(o -> Integer.parseInt((String)o));
}
```


### lift() operator
만약 우리가 복잡한 과정을 수행하는 오퍼레이터가 필요한데, 그것이 이미 존재하는 오퍼레이터들의 조합으로 가능하다면 궅이 같은 기능을 다시 만들지 말자.
간단히 이미 존재하는 오퍼레이터를 사용하거나, compose() 오퍼레이터를 이용하여 이것들을 조합하여 사용하자.
하지만 때로는 이것들로 해결하지 못하는 상황이 있을 수 있다.
이 경우, 우리는 lift() 오퍼레이터를 사용할 수 있다.

lift() 오퍼레이터는 ObservableOperator<R, T> 를 수신한다.

ObservableOperator<R, T> 는 아래 메서드를 구현한다.
```java
public Observer<? super T> apply(Observer<? super R> observer)
```
보다시피, 이 메서드는 Observer<R> (RxJava 1.x 에서는 Subscriber<R>) 는 Observer<T> 를 반환한다. 

compose() 오퍼레이터와 비교하여, lift() 오퍼레이터는 Observable 이 아닌 *Observer* 를 다루며, 처리 흐름이 위쪽 (업스트림) 방향이다. (다운스트림 -> 업스트림)

다음은 쉬운 이해를 위해 만든 단순한 오퍼레이터이며, 이것은 단순히 정수가 제공되면 정수개의 도트(*)로 변환한다.

[TestCase](https://github.com/myungpyo/study-rxjava2/blob/master/app/src/test/java/com/smp/rx2playground/OperatorLiftTest.java)
 
```java
Observable
    .range(1, 10)
    .lift(masking())
    .subscribe(System.out::println);

```

그리고 결과는 아래와 같다.

```java
*
**
***
****
*****
******
*******
********
*********
**********
```

자아.. 이 예제에서 사용한 masking() 오퍼레이터의 실제 구현부는 아래와 같다.

```java
private ObservableOperator<String, Integer> masking() {
    return new ObservableOperator<String, Integer>() {
        @Override
        public Observer<? super Integer> apply(Observer<? super String> observer) throws Exception {
            return new Observer<Integer>() {
                @Override
                public void onSubscribe(Disposable d) {
                    observer.onSubscribe(d);
                }

                @Override
                public void onNext(Integer integer) {
                    try {
                        Observable.
                            range(0, integer)
                            .map(value -> "*")
                            .reduce((val1, val2) -> val1 + val2)
                            .subscribe(observer::onNext, this::onError);
                    } catch (Throwable throwable) {
                        onError(throwable);
                    }
                }

                @Override
                public void onError(Throwable e) {
                    observer.onError(e);
                }

                @Override
                public void onComplete() {
                    observer.onComplete();
                }
            };
        }
    };
}
```

눈치챘겠지만, masking() 오퍼레이터는 String 타입 옵저버를 수신하여 업스트림을 위해 Integer 타입 옵저버를 반환하고 있다.
다시말해, 이 오퍼레이터는 Observable<Integer> 바로 다음에 사용될 수 있는 오퍼레이터이며, 그 후에 이걸 구독하고자하는 옵저버는 String 타입으로 구독해야 한다는 것이다. 
결과적으로, 이것은 정수 2를 '\*\*'로 방출한다. 

(주의 : 위 예제는 엉성하고 깊은 고려가 되지 않은 테스트용 예제이다. 실제 커스텀 오퍼레이터를 만들고자 할 때는, 오퍼레이터 이벤트 체인이 끊기지 않도록 보다 신중하게 고려하며 만들어야 한다.)
