### Advanced Operators
Now, we are talking about some advanced operators that provide with more various functionality.

### Operators per-stream basis.
#### Scan() operator
Scan() operator accumulates all the values of a stream.

[TestCase](https://github.com/myungpyo/study-rxjava2/blob/master/app/src/test/java/com/smp/rx2playground/OperatorScanTest.java)

![ScanOperator](http://reactivex.io/documentation/operators/images/scan.png)

Example of scan operator
```java
Observable.range(1, 10)
    .scan((val1, val2) -> val1 + val2)
    .subscribe(System.out::println);
```

#### Reduce() operator
Reduce() operator is similar to the scan() operator, except that it doesn't emit any intermediate values.
It just emits the result value.

[TestCase](https://github.com/myungpyo/study-rxjava2/blob/master/app/src/test/java/com/smp/rx2playground/OperatorReduceTest.java)

![ReduceOperator](http://reactivex.io/documentation/operators/images/reduce.png)

Example of reduce operator
```java
Observable.range(1, 10)
    .reduce((val1, val2) -> val1 + val2)
    .subscribe(System.out::println);
```

Reduce() operator can be implemented with map() operator and takeLast() operator like below.
```java
public <R> Observable<R> reduce(
    R initialValue,
    Func2<R, T, R> accumulator) {
    return scan(initialValue, accumulator).takeLast(1);
}

```
Note that scan() and reduce() operator act differently when you use them on the infinite observable.
The scan() operator emits accumulated value whenever it gets the source value from an upstream.
However the reduce() operator just never emits any value because it'll never get the terminal event.

#### collect() operator
If you simply want to collect values from upstream into mutable container like list, then use the collect() operator for it.

[TestCase](https://github.com/myungpyo/study-rxjava2/blob/master/app/src/test/java/com/smp/rx2playground/OperatorCollectTest.java)

![ReduceOperator](http://reactivex.io/documentation/operators/images/collect.png)

Example of collect operator
```java
Observable.range(1, 10)
    .collect(ArrayList::new, List::add)
    .map(Utils::collectionToString)
    .subscribe(System.out::println);

```

For your easy understanding, collectionToString is implemented like below.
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
When you are sure there is only one value in the upstream, you can use single() operator.
This operator raises error if there are two or more value before terminal event is reached.

[TestCase](https://github.com/myungpyo/study-rxjava2/blob/master/app/src/test/java/com/smp/rx2playground/OperatorSingleTest.java)

```java
Observable.range(1, 10)
    .single(0)
    .subscribe(System.out::println, System.out::println);
```
will raise error like below.
```bash
java.lang.IllegalArgumentException: Sequence contains more than one element!
```

#### distinct() operator
Every time a new value is emitted from the upstream, the distinct() operator internally makes sure such value did not occur before.
In other words, you can get rid of duplicated values from upstream.

[TestCase](https://github.com/myungpyo/study-rxjava2/blob/master/app/src/test/java/com/smp/rx2playground/OperatorDistinctTest.java)

![DistinctOperator](http://reactivex.io/documentation/operators/images/distinct.png)

```java
String[] students = {"Robert", "Mark", "Tim", "Jenifer", "Lucas", "Mark", "Jenifer"};

Observable.fromArray(students)
    .distinct()
    .subscribe(System.out::println, System.out::println);

```

The result from the above example is like below.

```bash
Robert
Mark
Tim
Jenifer
Lucas
```

#### distinctUntilChanged() operator
When you just want to receive a event that is changed compared to previously emitted value.

![DistinctUntilChangedOperator](http://reactivex.io/documentation/operators/images/distinctUntilChanged.key.png)

Using this operator, you can receive an event when it is actually changed.
A practical usecase for this operator is status to display on a screen.
When the state is not changed since displayed on a screen, there is no reason to redraw it.
In this case, you can effectively use this operator.

### Slicing and Dicing
`take(n)` operator will truncate will truncate the upstream prematurely after emitting only the first n events, and unsubscribe from upstream afterword.

`skip(n)` is the exact opposite of `take(n)`. It skips n values from the starting point and subscribe values afterword.
In this case, negative n is considered as zero, and the larger number then observable's length is simply considered as the same size with the observable's length.

And there are many other operator like these, I'll list them below.
`takeLast(n)`, `skipLast(n)`, `first()`, `last()`, `takeFirst(predicate)`, `takeUntil(predicate)`, `takeWhile(predicate)`, `elementAt(n)`, `...OrDefault()`
`count()`, `all(predicate)`, `exists(predicate)`, `contains(value)`

 ### Combining streams
 concat() operator (and concatWith() instance operator) concatenate two observable.
 If two observable is concatenated, the latter observable can be subscribed after the former is completed.
 By the observable's contracts, you can concat the head and the tail of a list.
 See below example.

 [TestCase](https://github.com/myungpyo/study-rxjava2/blob/master/app/src/test/java/com/smp/rx2playground/OperatorConcatTest.java)

 ```java
 Observable<Integer> numbers = Observable.range(1, 10);

Observable.concat(
    numbers.take(3),
    numbers.takeLast(3)
 ).subscribe(System.out::println);
 ```

 The result like below.

 ```bash
 1
 2
 3
 8
 9
 10
 ```

#### Comparison of concat(), merge() and switchOnNext() operator
As you already may know, concat() keeps source observable's order.
On the contrary, merge() eagerly consumes events from source observable and emits value as it pushed.
This is easy to understand.
But there is one thing to know. switchOnNext() operator.

Imagine, you have a stream of streams and the stream which emits event lately has higher priority than others.
This can be expressed by marble diagram like below.

![SwitchOnNext](http://reactivex.io/documentation/operators/images/switchDo.png)


#### groupBy() operator
Sometime you want to subscribe as grouped streams from an upstream event source.
Maybe you want to apply different additional operation along with its type.
In this case, you can use groupBy() operator.

![GroupBy](http://reactivex.io/documentation/operators/images/groupBy.c.png)

As you can see, groupBy() operator can make upstream event source emits observables that has only items with the same group.


Following is the test case for easy understanding.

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

The result is like below.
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

There are 3 types of robots: Labor, War and Harvest
All of them implement Robot class (Abstracted)

First of all, create observable from an array which contains some robots.

And apply groupBy() operator so that subscribe each stream of group.

Then, apply flatMap() operator so that can subscribe from each stream concurrently.

Finally, map each robot as string that is the result of calling move() method.

You can find each robot is created in the applicable factory and print its move() methods accurately.


### Reusing operator using compose()
When you use a set of operators frequently, you may want to create method to apply all the operators at once.
But it breaks the operator chain. As a developer who use Java language, maybe it is pretty tough thing to resolve this problem.
Because Java does not support the extensions.

In this case, you can use compose() operator. This operator consume an Observable<T> and emit Observable<R>.
Of course, T, R both can be the same type. In the middle of consuming and emitting process, you can apply any operator to upstream observable.

Following is the example that extract integers from Character array.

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
If you need a complex operator and it is sufficient with using already existed operators, do not reinvent the wheel.
Simply use the exist operator or compose them using compose() operator.
But sometimes there are situations that can not be resolved with those things.
In that case, you can use lift() operator.

lift() operator consumes ObservableOperator<R, T>.

ObservableOperator<R, T> implement below method.
```java
public Observer<? super T> apply(Observer<? super R> observer)
```
As you can see, this method receives Observer<R> which was called Subscriber<R> in RxJava1.x and return Observer<T>.

As compared with compose() operator, lift() operator deals with Observer (not Observable) and its processing direction is upward. (downstream to upstream)

Following is my simple operator that converts number to dots is prepared for easy understanding.

[TestCase](https://github.com/myungpyo/study-rxjava2/blob/master/app/src/test/java/com/smp/rx2playground/OperatorLiftTest.java)
 
```java
Observable
    .range(1, 10)
    .lift(masking())
    .subscribe(System.out::println);

```

And the result is like below.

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

Finally, the detail implementation of masking() operator is like below.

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

As you may be notified, the masking() operator receives String type observer and return Integer type observer for a upstream.
In other words, this operator can be applied right after a Observable<Integer> and the observer that want to subscribe this stream has to subscribe as String type.
As a result, it converts number 2 to '\*\*' (Integer to String)

(Notice : above example is my humble and careless implementation. When you make a custom operator, you should make a effort to implement more precisely considering continuous event chaining.)

